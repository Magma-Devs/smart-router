package rpcsmartrouter

import (
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// The two gates that stand before the write function, on routers booted the way the binary boots
// them. Each keeps a reply out of the cache and is counted under its own reason.

// bootedCounter reads a counter of a booted router, whose metrics are on the default registry: the
// sum of the family's series whose labels include want.
func bootedCounter(t *testing.T, family string, want map[string]string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	total := 0.0
	for _, f := range families {
		if f.GetName() != family {
			continue
		}
		for _, metric := range f.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			matches := true
			for name, value := range want {
				matches = matches && labels[name] == value
			}
			if matches {
				total += metric.GetCounter().GetValue()
			}
		}
	}
	return total
}

func TestCacheDecisions_AReplyServedWithoutItsExtension(t *testing.T) {
	archive := extensionslib.ArchiveExtension
	primaryCache, _ := startCacheServerForTest(t)
	u := newFakeUpstreams(t)
	server := bootArchiveBackupEndpoint(t, u.httpURL("/primary/"+upPruned), u.httpURL("/backup/"+upPruned), []string{archive}, primaryCache)
	require.NotNil(t, server.cacheFlights, "the router is built with its in-flight set")
	skipped := map[string]string{"spec": "ETH1", "method": "eth_getCode", "reason": common.CacheWriteSkipDegradedExtension}
	written := map[string]string{"spec": "ETH1", "method": "eth_getCode"}
	skippedBefore, writtenBefore := bootedCounter(t, "smartrouter_cache_write_skipped_total", skipped), bootedCounter(t, "smartrouter_cache_writes_total", written)

	response := relayGetCode(t, server, "latest", archive)

	require.Equal(t, archive, response.Header.Get(common.EXTENSION_UNAVAILABLE_HEADER_NAME), "the reply was served without archive")
	require.Equal(t, skippedBefore+1, bootedCounter(t, "smartrouter_cache_write_skipped_total", skipped))
	require.Equal(t, writtenBefore, bootedCounter(t, "smartrouter_cache_writes_total", written))
}

// The winner of a cross-validated request is decided on once, after the round, and its two attempts
// not at all: one skip, not three.
func TestCacheDecisions_ACrossValidatedWinnerServedWithoutItsExtension(t *testing.T) {
	archive := extensionslib.ArchiveExtension
	primaryCache, _ := startCacheServerForTest(t)
	u := newFakeUpstreams(t)
	primary := func(name, path string, addons ...string) *routersession.RPCStaticProviderEndpoint {
		return &routersession.RPCStaticProviderEndpoint{
			Name: name, ChainID: "ETH1", ApiInterface: "jsonrpc",
			NodeUrls: []common.NodeUrl{{Url: u.httpURL(path), Addons: addons}},
		}
	}
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
		primary("archive-1", "/archive-1/"+upArchive, archive),
		primary("archive-2", "/archive-2/"+upArchive, archive),
		primary("pruned-1", "/pruned-1/"+upPruned),
		primary("pruned-2", "/pruned-2/"+upPruned),
	}, nil, primaryCache)
	headers := map[string]string{
		common.EXTENSION_OVERRIDE_HEADER_NAME:              archive,
		common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "2",
		common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "2",
	}
	blocked := maps.Clone(headers)
	blocked[common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME] = "archive-1,archive-2"
	method := map[string]string{"spec": "ETH1", "method": "eth_getCode"}
	skipped := map[string]string{"spec": "ETH1", "method": "eth_getCode", "reason": common.CacheWriteSkipDegradedExtension}
	skippedBefore, allSkippedBefore := bootedCounter(t, "smartrouter_cache_write_skipped_total", skipped), bootedCounter(t, "smartrouter_cache_write_skipped_total", method)
	writtenBefore := bootedCounter(t, "smartrouter_cache_writes_total", method)

	response := relayGetCodeWithHeaders(t, server, "latest", blocked)

	require.Equal(t, "success", response.Header.Get(common.CROSS_VALIDATION_STATUS_HEADER_NAME))
	require.Equal(t, archive, response.Header.Get(common.EXTENSION_UNAVAILABLE_HEADER_NAME))
	require.Equal(t, skippedBefore+1, bootedCounter(t, "smartrouter_cache_write_skipped_total", skipped), "the winner is decided on once")
	require.Equal(t, allSkippedBefore+1, bootedCounter(t, "smartrouter_cache_write_skipped_total", method), "and its attempts are not")
	require.Equal(t, writtenBefore, bootedCounter(t, "smartrouter_cache_writes_total", method))

	// The control: the same request served by the archive nodes has its winner written, once.
	response = relayGetCodeWithHeaders(t, server, "latest", headers)
	require.Equal(t, "success", response.Header.Get(common.CROSS_VALIDATION_STATUS_HEADER_NAME))
	require.Empty(t, response.Header.Get(common.EXTENSION_UNAVAILABLE_HEADER_NAME))
	require.Equal(t, writtenBefore+1, bootedCounter(t, "smartrouter_cache_writes_total", method))
	require.Equal(t, allSkippedBefore+1, bootedCounter(t, "smartrouter_cache_write_skipped_total", method))
}

func TestCacheDecisions_AReplyFromAURLHeldOutOfRotation(t *testing.T) {
	u := newFakeUpstreams(t)
	_, server := bootEndpointRouter(t, "ETH1", "jsonrpc", "../../specs/ethereum.json", []*routersession.RPCStaticProviderEndpoint{{
		Name: "primary-1", ChainID: "ETH1", ApiInterface: "jsonrpc",
		NodeUrls: []common.NodeUrl{{Url: u.httpURL("/primary/" + upArchive)}},
	}}, nil, &recordingCacheBackend{})
	endpoints := server.sessionManager.GetAllDirectRPCEndpoints()
	require.Len(t, endpoints, 1)
	endpoints[0].Endpoint.AddStateReason(routersession.EndpointDisableVerificationInconclusive, time.Now(), 0)
	require.False(t, endpoints[0].Endpoint.IsUsable(), "held out of rotation")
	skipped := map[string]string{"spec": "ETH1", "method": "eth_getBlockByNumber", "reason": common.CacheWriteSkipUnverifiedURL}
	written := map[string]string{"spec": "ETH1", "method": "eth_getBlockByNumber"}
	skippedBefore, writtenBefore := bootedCounter(t, "smartrouter_cache_write_skipped_total", skipped), bootedCounter(t, "smartrouter_cache_writes_total", written)

	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x%x",false]}`, int64(upLatest-10))
	response := relayBody(t, server, body)

	require.Equal(t, "primary-1", response.Header.Get(common.PROVIDER_ADDRESS_HEADER_NAME), "the route's last url serves")
	require.Equal(t, skippedBefore+1, bootedCounter(t, "smartrouter_cache_write_skipped_total", skipped))
	require.Equal(t, writtenBefore, bootedCounter(t, "smartrouter_cache_writes_total", written))
}
