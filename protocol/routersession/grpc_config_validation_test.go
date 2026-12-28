package routersession

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/testcert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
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

// One rule says which gRPC node urls the router relays to (MAG-6219). Boot refuses a url by it, where
// its chain has another, and the connection a relay takes fails by it before it dials.
func TestGRPCNodeURLRuleIsOneAtBootAndOnTheRelay(t *testing.T) {
	const noScheme, plaintext = "the url needs a grpcs:// scheme", "grpc:// sends in plaintext"
	plaintextAllowed := common.GrpcConfig{AllowInsecure: true}
	useTLS := common.AuthConfig{UseTLS: true}
	for _, tc := range []struct {
		name   string
		url    common.NodeUrl
		reason string // "" for a url the router relays to
	}{
		{"grpcs", common.NodeUrl{Url: "grpcs://node.example:443"}, ""},
		{"grpcs in capitals", common.NodeUrl{Url: "GRPCS://node.example:443"}, ""},
		{"grpc, plaintext allowed", common.NodeUrl{Url: "grpc://node.example:9090", GrpcConfig: plaintextAllowed}, ""},
		{"grpc over TLS", common.NodeUrl{Url: "grpc://node.example:443", AuthConfig: useTLS}, ""},
		{"grpc, plaintext not allowed", common.NodeUrl{Url: "grpc://node.example:9090"}, plaintext},
		{"grpc, an untrusted certificate allowed", common.NodeUrl{Url: "grpc://node.example:9090", AuthConfig: common.AuthConfig{AllowInsecure: true}}, plaintext},
		{"a host and port", common.NodeUrl{Url: "node.example:443"}, noScheme},
		{"an address and port", common.NodeUrl{Url: "127.0.0.1:9090"}, noScheme},
		{"a host and port, over TLS", common.NodeUrl{Url: "node.example:443", AuthConfig: useTLS}, noScheme},
		{"a host and port, plaintext allowed", common.NodeUrl{Url: "node.example:9090", GrpcConfig: plaintextAllowed}, noScheme},
		{"https", common.NodeUrl{Url: "https://node.example:443"}, noScheme},
		{"a url that does not parse", common.NodeUrl{Url: "grpcs://node.example:port"}, "invalid port"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := grpcProvider("COSMOSHUB", "node", common.GrpcConfig{})
			provider.NodeUrls = append(provider.NodeUrls, tc.url)
			refusals := GRPCConfigRefusals([]*RPCStaticProviderEndpoint{provider}, nil)

			relayErr := (&GRPCDirectRPCConnection{nodeUrl: tc.url}).validateURL()

			if tc.reason == "" {
				require.Empty(t, refusals)
				require.NoError(t, relayErr)
				return
			}
			require.Len(t, refusals, 1, "boot refuses the url, and only it")
			require.Contains(t, refusals[0].Reason, tc.reason)
			require.NotContains(t, refusals[0].Reason, "node.example", "a log line names the node by its provider")
			require.ErrorContains(t, relayErr, tc.reason)
		})
	}

	// The ticket's config: two providers, neither url with a scheme. The chain has nothing else to
	// serve from, so both stay (TestGRPCConfigRefusals_AChainWhoseEveryStaticURLIsInvalidKeepsThem),
	// and boot says why they will answer nothing.
	var bare []*RPCStaticProviderEndpoint
	for _, name := range []string{"p1", "p2"} {
		provider := grpcProvider("FETCHHUB", name)
		provider.NodeUrls = []common.NodeUrl{{Url: name + ".example:443"}}
		bare = append(bare, provider)
	}
	require.Empty(t, GRPCConfigRefusals(bare, nil))
	warnings := GRPCConfigWarnings(bare, nil)
	require.Len(t, warnings, 2)
	require.Contains(t, warnings[0].Reason, "fails every request before dialing, as before: "+noScheme)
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

// grpc:// with auth-config use-tls is a TLS connection, so it needs no allow-insecure: boot verification
// and the stream pool always dialed it so, and a relay refused it as plaintext (MAG-6219).
func TestGRPCNodeURLOverUseTLSIsDialedWithTLS(t *testing.T) {
	serverTLS, serverCA, _ := testcert.SelfSigned(t)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLS)))
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	connection, err := NewDirectRPCConnection(ctx, common.NodeUrl{Url: "grpc://" + lis.Addr().String(), AuthConfig: common.AuthConfig{UseTLS: true, CaCert: serverCA}}, 1, spectypes.APIInterfaceGrpc)
	require.NoError(t, err)
	defer connection.Close()
	relay, ok := connection.(*GRPCDirectRPCConnection)
	require.True(t, ok)
	require.NoError(t, relay.initialize(ctx))
	require.True(t, relay.poolTransportIsSecure())
}
