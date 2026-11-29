package rpcsmartrouter

import (
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// One gRPC node url the router cannot run as written no longer stops every chain (MAG-5134): it is
// refused, its provider keeps its other urls, a listener whose chain lost every static provider is
// not started, and the rest of the config boots. Only a config with no listener left is refused.
func TestRefuseGRPCConfigs_RefusesTheURLNotTheProcess(t *testing.T) {
	provider := func(chainID, name, apiInterface string, configs ...common.GrpcConfig) *routersession.RPCStaticProviderEndpoint {
		p := &routersession.RPCStaticProviderEndpoint{ChainID: chainID, Name: name, ApiInterface: apiInterface}
		for i, config := range configs {
			p.NodeUrls = append(p.NodeUrls, common.NodeUrl{Url: "grpcs://" + name + string(rune('a'+i)) + ".example:443", GrpcConfig: config})
		}
		return p
	}
	listener := func(chainID, apiInterface string) *routersession.RPCEndpoint {
		return &routersession.RPCEndpoint{ChainID: chainID, ApiInterface: apiInterface, NetworkAddress: "127.0.0.1:0"}
	}
	valid := common.GrpcConfig{}
	invalid := common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceHybrid} // no descriptor-set-path

	cosmos, sui, eth := listener("COSMOSHUB", spectypes.APIInterfaceGrpc), listener("SUI", spectypes.APIInterfaceGrpc), listener("ETH1", spectypes.APIInterfaceJsonRPC)
	static := []*routersession.RPCStaticProviderEndpoint{
		provider("COSMOSHUB", "c1", spectypes.APIInterfaceGrpc, invalid, valid),
		provider("SUI", "s1", spectypes.APIInterfaceGrpc, invalid),
		provider("ETH1", "e1", spectypes.APIInterfaceJsonRPC, common.GrpcConfig{DescriptorSource: "bogus"}),
	}
	backup := []*routersession.RPCStaticProviderEndpoint{provider("SUI", "s2", spectypes.APIInterfaceGrpc, valid)}

	listeners, keptStatic, keptBackup, err := refuseGRPCConfigs([]*routersession.RPCEndpoint{cosmos, sui, eth}, static, backup)
	require.NoError(t, err, "the process boots")
	require.Equal(t, []*routersession.RPCEndpoint{cosmos, eth}, listeners, "SUI lost its only static gRPC url; the other listeners stay")
	require.Len(t, keptStatic, 2)
	require.Equal(t, "c1", keptStatic[0].Name)
	require.Len(t, keptStatic[0].NodeUrls, 1, "c1 keeps its valid url")
	require.Same(t, static[2], keptStatic[1], "a jsonrpc provider is not checked")
	require.Equal(t, backup, keptBackup, "a valid backup is kept")

	_, _, _, err = refuseGRPCConfigs([]*routersession.RPCEndpoint{sui}, static[1:2], nil)
	require.Error(t, err, "with no listener left, the config is refused")
}
