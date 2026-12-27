package rpcsmartrouter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// methodLabels is every value of a method or function label gatherer's series carry for spec on
// apiInterface.
func methodLabels(t *testing.T, gatherer prometheus.Gatherer, spec, apiInterface string) map[string]bool {
	t.Helper()
	families, err := gatherer.Gather()
	require.NoError(t, err)
	values := map[string]bool{}
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			if labels["spec"] != spec || labels["apiInterface"] != apiInterface {
				continue
			}
			for _, name := range []string{"method", "function"} {
				if value, ok := labels[name]; ok {
					values[value] = true
				}
			}
		}
	}
	return values
}

// MAG-5258 through the real boot and a real request: a REST endpoint registers its chain's route
// words with the router's metrics, and a request that matches no api is labelled by its own path,
// with the route words its spec names kept and the values replaced. COSMOSHUB serves
// .../withdraw_address over GET, so a POST to it matches no api (COSMOSHUB has a POST collection, so
// the request is relayed as an unlisted read). Its label keeps "withdraw_address", 16 characters,
// and loses the address beside it; without the registration both would be {}.
func TestARealUnmatchedRESTRequestIsLabelledByItsShape(t *testing.T) {
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(node.Close)

	server := bootEndpoint(t, "COSMOSHUB", spectypes.APIInterfaceRest, "../../specs/", []*routersession.RPCStaticProviderEndpoint{{
		Name: "primary-1", ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest,
		// The node answers {} to everything, so it skips the spec's checks, as a url may (skip-verifications).
		NodeUrls: []common.NodeUrl{{Url: node.URL, SkipVerifications: []string{common.SkipVerificationsWildcard}}},
	}}, nil, nil)

	const path = "/cosmos/distribution/v1beta1/delegators/cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq/withdraw_address"
	ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), 5_258_300), relayEndShortWait)
	defer cancel()
	parsed, err := server.chainParser.ParseMsg(path, []byte("{}"), http.MethodPost, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	require.Equal(t, chainlib.DefaultApiName+path, parsed.GetApi().GetName(), "precondition: no api matched, so the api is named by the path")
	_, err = server.SendRelay(ctx, path, "{}", http.MethodPost, relayEndNoCustomerID, "", nil, nil)
	require.NoError(t, err)

	labels := methodLabels(t, prometheus.DefaultGatherer, "COSMOSHUB", spectypes.APIInterfaceRest)
	require.True(t, labels["Default-/cosmos/distribution/v1beta1/delegators/{}/withdraw_address"],
		"the spec's route word stays and the address is replaced; labels written: %v", labels)
	require.False(t, labels["Default-"+path], "the address never reaches a label")
}

// MAG-5258 leaves Tendermint RPC on main's rule. A URI GET names its method by URL too, but the
// parser gives an unlisted method the same api name a JSON-RPC body gives it, and that name is also
// the reply's router-user-request-type (rpcsmartrouter_server.go, appendHeadersToRelayResult) and
// the usage record's api_method (SendParsedRelay sets analytics.ApiMethod from it). Through the
// real boot of a Tendermint RPC endpoint and a real URI GET: the name, the header and api_method are
// main's. The label keeps main's shape, which no route word reshapes (boot registers none for
// Tendermint), cut to 64 bytes as every unlisted name off REST is (Part I line 904). Main labelled
// this 70-byte name whole. On smartrouter_requests_outcome_total the same request is Default-REDACTED
// (TestCustomerOutcome_AnUnlistedTendermintMethodIsCutInABodyAndWithheldInAURI).
func TestATendermintURIKeepsMainsNameAndHeaderAndCutsItsLabel(t *testing.T) {
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{}}`))
	}))
	t.Cleanup(node.Close)

	server := bootEndpoint(t, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "../../specs/", []*routersession.RPCStaticProviderEndpoint{{
		Name: "primary-1", ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceTendermintRPC,
		// The node answers the same to everything, so it skips the spec's checks, as a url may.
		NodeUrls: []common.NodeUrl{{Url: node.URL, SkipVerifications: []string{common.SkipVerificationsWildcard}}},
	}}, nil, nil)

	const uri = "consensus_params/cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq"
	name := chainlib.DefaultApiName + uri // main's: no leading slash, the path as the URI gave it
	ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), 5_258_400), relayEndShortWait)
	defer cancel()
	analytics := &metrics.RelayMetrics{}
	// The URI listener's own call: the path and query, no body, no connection type.
	result, err := server.SendRelay(ctx, uri, "", "", relayEndNoCustomerID, "", analytics, nil)
	require.NoError(t, err)
	require.NotNil(t, result.GetReply())

	header := ""
	for _, md := range result.GetReply().GetMetadata() {
		if md.Name == common.USER_REQUEST_TYPE {
			header = md.Value
		}
	}
	require.Equal(t, name, header, "the client's router-user-request-type is main's api name")
	require.Equal(t, name, analytics.ApiMethod, "the usage record's api_method is main's api name")

	require.Greater(t, len(name), 64, "precondition: the name is longer than the cut")
	labels := methodLabels(t, prometheus.DefaultGatherer, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC)
	require.True(t, labels[name[:64]], "the label is main's name, with no leading slash as it came, cut to 64 bytes; labels written: %v", labels)
	require.False(t, labels[name], "the whole name is no label")
}

// A JSON-RPC body batch on Tendermint RPC whose first method is written as a path is a batch like any
// other, through the real parser: its api name begins "Default-/" as an unmatched REST path's does,
// yet its label is its batch: signature and smartrouter_batch_size takes its sample. No label rule
// reads "came by URL" from a name, which a body can write (MAG-5258).
func TestATendermintBodyBatchWithAPathMethodIsABatch(t *testing.T) {
	parser := relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC)
	body := `[{"jsonrpc":"2.0","id":1,"method":"/x","params":[]},{"jsonrpc":"2.0","id":2,"method":"status","params":[]},{"jsonrpc":"2.0","id":3,"method":"abci_info","params":[]}]`
	message, err := parser.ParseMsg("", []byte(body), "", nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	name := message.GetApi().GetName()
	require.True(t, strings.HasPrefix(name, chainlib.DefaultApiName+"/"), "precondition: the batch's name begins as an unmatched REST path's does: %q", name)

	registry := prometheus.NewRegistry()
	manager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: registry})
	manager.RecordDirectRelayEnd("COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "node-1", name, 1, metrics.RelayOutcomeSuccess, &metrics.RelayMetrics{})

	labels := methodLabels(t, registry, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC)
	require.True(t, labels["batch:Default-/x+abci_info+status"], "%q keeps its batch signature; labels written: %v", name, labels)

	families, err := registry.Gather()
	require.NoError(t, err)
	var samples uint64
	for _, family := range families {
		if family.GetName() != "smartrouter_batch_size" {
			continue
		}
		for _, metric := range family.GetMetric() {
			samples += metric.GetHistogram().GetSampleCount()
		}
	}
	require.Equal(t, uint64(1), samples, "the batch is observed once on the relay's end")
}
