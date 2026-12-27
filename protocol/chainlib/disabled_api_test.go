package chainlib

import (
	"net/http"
	"strings"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/stretchr/testify/require"
)

// MAG-4185: an api the spec marks enabled:false used to be dropped at load, so a request for it
// missed the lookup and was relayed as a Default- api (one provider, cacheable, latest-block
// parsing). It must be refused instead.

func jsonrpcCollection(addon string, apis ...*spectypes.Api) *spectypes.ApiCollection {
	return &spectypes.ApiCollection{
		Enabled: true,
		CollectionData: spectypes.CollectionData{
			ApiInterface: spectypes.APIInterfaceJsonRPC,
			Type:         http.MethodPost,
			AddOn:        addon,
		},
		Apis: apis,
	}
}

func parseJSONRPC(t *testing.T, parser *JsonRPCChainParser, method string) (ChainMessage, error) {
	t.Helper()
	body := `{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":[]}`
	return parser.ParseMsg("", []byte(body), http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
}

// An importing spec that disables an inherited method, the shape OPTM uses for eth_sendTransaction
// and TRX for eth_sendRawTransaction, built on the real ETH1 and expanded the way the router
// expands specs at boot.
func TestDisabledApi_InheritedOverrideIsRefused(t *testing.T) {
	specs, err := specutils.GetAllSpecsFromFile("../../specs/ethereum.json")
	require.NoError(t, err)
	specs["OPTM"] = spectypes.Spec{
		Index:   "OPTM",
		Name:    "optimism mainnet",
		Enabled: true,
		Imports: []string{"ETH1"},
		ApiCollections: []*spectypes.ApiCollection{jsonrpcCollection("", &spectypes.Api{
			Name:         "eth_sendTransaction",
			Enabled:      false,
			ComputeUnits: 10,
			BlockParsing: spectypes.BlockParser{ParserArg: []string{""}, ParserFunc: spectypes.PARSER_FUNC_EMPTY},
			Category:     spectypes.SpecCategory{Deterministic: true},
		})},
	}
	specs["OPTMS"] = spectypes.Spec{
		Index:          "OPTMS",
		Name:           "optimism sepolia",
		Enabled:        true,
		Imports:        []string{"OPTM"},
		ApiCollections: []*spectypes.ApiCollection{jsonrpcCollection("")},
	}
	spec, err := specutils.ExpandSpecWithDependencies(specs, "OPTMS")
	require.NoError(t, err)

	parser, err := NewJrpcChainParser()
	require.NoError(t, err)
	parser.SetSpec(*spec)

	_, err = parseJSONRPC(t, parser, "eth_sendTransaction")
	require.ErrorContains(t, err, "api is disabled")
	require.ErrorIs(t, err, common.APIDisabledError, "the listener refuses it with 400 REQUEST_REFUSED (MAG-5247)")

	// The rest of the inherited spec is untouched, the write ETH1 keeps enabled included.
	msg, err := parseJSONRPC(t, parser, "eth_sendRawTransaction")
	require.NoError(t, err)
	require.Equal(t, "eth_sendRawTransaction", msg.GetApi().Name)
	msg, err = parseJSONRPC(t, parser, "eth_chainId")
	require.NoError(t, err)
	require.Equal(t, "eth_chainId", msg.GetApi().Name)

	// A method no spec names still falls through to a Default- api, as before.
	msg, err = parseJSONRPC(t, parser, "vendor_somethingElse")
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(msg.GetApi().Name, DefaultApiName))

	// A batch carrying the disabled method is refused whole, like any batch with an element the
	// parser rejects.
	_, err = parser.ParseMsg("", []byte(`[{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_sendTransaction","params":[]}]`),
		http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.ErrorContains(t, err, "api is disabled")
	require.ErrorIs(t, err, common.APIDisabledError)
}

// A method one collection disables and another serves stays served, whichever loads first.
func TestDisabledApi_EnabledEntryWinsInEitherOrder(t *testing.T) {
	disabled := &spectypes.Api{Name: "debug_traceCall", Enabled: false}
	enabled := &spectypes.Api{Name: "debug_traceCall", Enabled: true, ComputeUnits: 7}
	for name, collections := range map[string][]*spectypes.ApiCollection{
		"disabled first": {jsonrpcCollection("", disabled), jsonrpcCollection("", enabled)},
		"enabled first":  {jsonrpcCollection("", enabled), jsonrpcCollection("", disabled)},
	} {
		t.Run(name, func(t *testing.T) {
			spec := spectypes.Spec{Index: "TEST", Enabled: true, ApiCollections: collections}
			_, serverApis, _, _, _, _ := getServiceApis(spec, spectypes.APIInterfaceJsonRPC)
			apiCont, ok := serverApis[ApiKey{Name: "debug_traceCall", ConnectionType: http.MethodPost}]
			require.True(t, ok)
			require.True(t, apiCont.api.Enabled)
			require.Equal(t, uint64(7), apiCont.api.ComputeUnits)
		})
	}
}

// With an internal path, the bare key is still taken by the first enabled collection, and a
// disabled entry under one path does not shadow the method enabled under another.
func TestDisabledApi_InternalPathBareKey(t *testing.T) {
	onPath := func(path string, api *spectypes.Api) *spectypes.ApiCollection {
		collection := jsonrpcCollection("", api)
		collection.CollectionData.InternalPath = path
		return collection
	}
	spec := spectypes.Spec{Index: "TEST", Enabled: true, ApiCollections: []*spectypes.ApiCollection{
		onPath("/a", &spectypes.Api{Name: "m", Enabled: false}),
		onPath("/b", &spectypes.Api{Name: "m", Enabled: true, ComputeUnits: 2}),
		onPath("/c", &spectypes.Api{Name: "m", Enabled: true, ComputeUnits: 3}),
	}}
	_, serverApis, _, _, _, _ := getServiceApis(spec, spectypes.APIInterfaceJsonRPC)

	require.False(t, serverApis[ApiKey{Name: "m", ConnectionType: http.MethodPost, InternalPath: "/a"}].api.Enabled)
	require.True(t, serverApis[ApiKey{Name: "m", ConnectionType: http.MethodPost, InternalPath: "/b"}].api.Enabled)
	bare := serverApis[ApiKey{Name: "m", ConnectionType: http.MethodPost}]
	require.True(t, bare.api.Enabled)
	require.Equal(t, uint64(2), bare.api.ComputeUnits, "the first enabled collection keeps the bare key")
}

// REST ranks a disabled path against the enabled ones like any other: a disabled literal path is
// refused even where an enabled placeholder sibling also covers it, and the sibling keeps serving
// every other path.
func TestDisabledApi_RestLiteralBeatsPlaceholder(t *testing.T) {
	spec := spectypes.Spec{Index: "TEST", Enabled: true, ApiCollections: []*spectypes.ApiCollection{{
		Enabled:        true,
		CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceRest, Type: http.MethodGet},
		Apis: []*spectypes.Api{
			{Name: "/tx/broadcast", Enabled: false},
			{Name: "/tx/{hash}", Enabled: true},
		},
	}}}
	parser, err := NewRestChainParser()
	require.NoError(t, err)
	parser.SetSpec(spec)

	_, err = parser.getSupportedApi("/tx/broadcast", http.MethodGet)
	require.ErrorContains(t, err, "api is disabled")

	apiCont, err := parser.getSupportedApi("/tx/0xabc", http.MethodGet)
	require.NoError(t, err)
	require.Equal(t, "/tx/{hash}", apiCont.api.Name)
}

// The readers that list what the spec serves keep answering as if the disabled api were absent.
func TestDisabledApi_NameReadersSkipIt(t *testing.T) {
	spec := spectypes.Spec{Index: "TEST", Enabled: true, ApiCollections: []*spectypes.ApiCollection{jsonrpcCollection("",
		&spectypes.Api{Name: "eth_sendTransaction", Enabled: false, Category: spectypes.SpecCategory{Stateful: 1}},
		&spectypes.Api{Name: "eth_chainId", Enabled: true},
	)}}
	parser, err := NewJrpcChainParser()
	require.NoError(t, err)
	parser.SetSpec(spec)

	require.False(t, parser.ApiNameDefined("eth_sendTransaction"))
	require.False(t, parser.ApiHasStatefulCategory("eth_sendTransaction"))
	require.Empty(t, parser.ApiNamesLike("ETH_SENDTRANSACTION"))
	require.True(t, parser.ApiNameDefined("eth_chainId"))
}

// MAG-5931: a collection the spec disables was skipped whole, so a method that only it declares
// missed the lookup and was relayed as a Default- api, as a disabled api was before MAG-4185. Its
// apis are now kept as disabled entries, and nothing else of the collection loads.

// tempoCatalog is the real ETH1 plus TEMPO's shape: a spec that imports ETH1 and disables its
// bundler collection without listing the methods. It returns that collection too.
func tempoCatalog(t *testing.T) (map[string]spectypes.Spec, *spectypes.ApiCollection) {
	t.Helper()
	specs, err := specutils.GetAllSpecsFromFile("../../specs/ethereum.json")
	require.NoError(t, err)
	bundler := jsonrpcCollection("bundler")
	bundler.Enabled = false
	specs["TEMPO"] = spectypes.Spec{
		Index:          "TEMPO",
		Name:           "tempo mainnet",
		Enabled:        true,
		Imports:        []string{"ETH1"},
		ApiCollections: []*spectypes.ApiCollection{bundler, jsonrpcCollection("")},
	}
	return specs, bundler
}

// expandedJSONRPCParser expands index from specs the way the router does at boot and loads it in a JSON-RPC parser.
func expandedJSONRPCParser(t *testing.T, specs map[string]spectypes.Spec, index string) *JsonRPCChainParser {
	t.Helper()
	spec, err := specutils.ExpandSpecWithDependencies(specs, index)
	require.NoError(t, err)
	parser, err := NewJrpcChainParser()
	require.NoError(t, err)
	parser.SetSpec(*spec)
	return parser
}

// TEMPO's shape, built on the real ETH1 and expanded the way the router expands specs at boot. The
// disabled collection inherits ETH1's five enabled ERC-4337 apis, so only the collection says they
// are off.
func TestDisabledCollection_InheritedCollectionIsRefused(t *testing.T) {
	specs, bundler := tempoCatalog(t)
	spec, err := specutils.ExpandSpecWithDependencies(specs, "TEMPO")
	require.NoError(t, err)
	require.False(t, bundler.Enabled)
	require.Len(t, bundler.Apis, 5, "the disabled collection inherits ETH1's bundler apis")

	parser, err := NewJrpcChainParser()
	require.NoError(t, err)
	parser.SetSpec(*spec)

	for _, api := range bundler.Apis {
		_, err = parseJSONRPC(t, parser, api.Name)
		require.ErrorContains(t, err, "api is disabled", api.Name)
		// The table holds a disabled copy. The api itself is ETH1's enabled one and stays so.
		require.True(t, api.Enabled, api.Name)
	}
	require.False(t, parser.ApiNameDefined("eth_supportedEntryPoints"))

	msg, err := parseJSONRPC(t, parser, "eth_chainId")
	require.NoError(t, err)
	require.Equal(t, "eth_chainId", msg.GetApi().Name)
	msg, err = parseJSONRPC(t, parser, "vendor_somethingElse")
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(msg.GetApi().Name, DefaultApiName))

	// The collection is still not served: no add-on, no verification, no collection entry.
	require.False(t, parser.isAddon("bundler"))
	_, ok := parser.apiCollections[CollectionKey{ConnectionType: http.MethodPost, Addon: "bundler"}]
	require.False(t, ok)
	_, ok = parser.verifications[VerificationKey{Addon: "bundler"}]
	require.False(t, ok)
}

var erc4337Methods = []string{
	"eth_sendUserOperation", "eth_estimateUserOperationGas", "eth_getUserOperationByHash",
	"eth_getUserOperationReceipt", "eth_supportedEntryPoints",
}

// TEMPOT's shape: a spec that imports TEMPO and declares no bundler collection. Expansion dropped
// TEMPO's disabled one, so TEMPOT relayed the ERC-4337 methods as Default- apis. It now carries the
// collection, still disabled, and refuses them, while nothing else about TEMPOT changes.
func TestDisabledCollection_ImportedCollectionIsRefused(t *testing.T) {
	specs, _ := tempoCatalog(t)
	specs["TEMPOT"] = spectypes.Spec{
		Index:          "TEMPOT",
		Name:           "tempo testnet",
		Enabled:        true,
		Imports:        []string{"TEMPO"},
		ApiCollections: []*spectypes.ApiCollection{jsonrpcCollection("")},
	}
	parser := expandedJSONRPCParser(t, specs, "TEMPOT")

	for _, method := range erc4337Methods {
		_, err := parseJSONRPC(t, parser, method)
		require.ErrorContains(t, err, "api is disabled", method)
	}
	msg, err := parseJSONRPC(t, parser, "eth_chainId")
	require.NoError(t, err)
	require.Equal(t, "eth_chainId", msg.GetApi().Name)
	msg, err = parseJSONRPC(t, parser, "vendor_somethingElse")
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(msg.GetApi().Name, DefaultApiName))
	require.False(t, parser.isAddon("bundler"), "the carried collection is not served")
}

// A spec that imports TEMPO and declares the bundler collection enabled serves what it declares,
// whatever TEMPO says. Expansion never fills an enabled collection from a disabled one, so a method
// it does not declare again stays undeclared and is relayed as a Default- api, as before.
func TestDisabledCollection_ReenabledByImporterIsServed(t *testing.T) {
	specs, _ := tempoCatalog(t)
	specs["TEMPOT"] = spectypes.Spec{
		Index:   "TEMPOT",
		Name:    "tempo testnet",
		Enabled: true,
		Imports: []string{"TEMPO"},
		ApiCollections: []*spectypes.ApiCollection{
			jsonrpcCollection("bundler", &spectypes.Api{
				Name:         "eth_supportedEntryPoints",
				Enabled:      true,
				ComputeUnits: 10,
				BlockParsing: spectypes.BlockParser{ParserArg: []string{""}, ParserFunc: spectypes.PARSER_FUNC_EMPTY},
			}),
			jsonrpcCollection(""),
		},
	}
	parser := expandedJSONRPCParser(t, specs, "TEMPOT")

	msg, err := parseJSONRPC(t, parser, "eth_supportedEntryPoints")
	require.NoError(t, err)
	require.Equal(t, "eth_supportedEntryPoints", msg.GetApi().Name)
	require.True(t, parser.isAddon("bundler"))
	msg, err = parseJSONRPC(t, parser, "eth_sendUserOperation")
	require.NoError(t, err)
	require.Equal(t, DefaultApiName+"eth_sendUserOperation", msg.GetApi().Name)
}

// A method that a disabled collection and an enabled one both declare is served whichever loads
// first, on one key and across internal paths. Both collections hold the same *Api, as a disabled
// collection holds the parent's apis it inherits, and it is not switched off in place.
func TestDisabledCollection_EnabledEntryWinsInEitherOrder(t *testing.T) {
	shared := &spectypes.Api{Name: "debug_traceCall", Enabled: true, ComputeUnits: 7}
	for _, tc := range []struct {
		name                      string
		disabledPath, enabledPath string
	}{
		{name: "same key"},
		{name: "other paths", disabledPath: "/a", enabledPath: "/b"},
	} {
		disabled := jsonrpcCollection("debug", shared)
		disabled.Enabled = false
		disabled.CollectionData.InternalPath = tc.disabledPath
		enabled := jsonrpcCollection("", shared)
		enabled.CollectionData.InternalPath = tc.enabledPath
		for order, collections := range map[string][]*spectypes.ApiCollection{
			"disabled first": {disabled, enabled},
			"enabled first":  {enabled, disabled},
		} {
			t.Run(tc.name+", "+order, func(t *testing.T) {
				parser, err := NewJrpcChainParser()
				require.NoError(t, err)
				parser.SetSpec(spectypes.Spec{Index: "TEST", Enabled: true, ApiCollections: collections})

				apiCont, err := parser.getSupportedApi("debug_traceCall", http.MethodPost, "")
				require.NoError(t, err)
				require.True(t, apiCont.api.Enabled)
				require.Empty(t, apiCont.collectionKey.Addon, "the enabled collection holds the key")
				require.True(t, shared.Enabled, "the shared api is not switched off in place")

				if tc.disabledPath != "" {
					_, err = parser.getSupportedApi("debug_traceCall", http.MethodPost, tc.disabledPath)
					require.ErrorContains(t, err, "api is disabled", "the disabled collection's own path")
				}
			})
		}
	}
}

// A disabled collection only fills keys that no enabled collection declares, so an entry an
// enabled collection made stays as it was even when it is switched off, whichever loads first.
// AVAX's shape: the root debug collection is a disabled template, and the /C/rpc one that
// inherits it switches some of the same methods off itself.
func TestDisabledCollection_FillsOnlyUndeclaredKeys(t *testing.T) {
	ownOff := jsonrpcCollection("debug", &spectypes.Api{Name: "debug_getRawBlock", Enabled: false})
	ownOff.CollectionData.InternalPath = "/C/rpc"
	template := jsonrpcCollection("debug", &spectypes.Api{Name: "debug_getRawBlock", Enabled: true})
	template.Enabled = false
	for order, collections := range map[string][]*spectypes.ApiCollection{
		"disabled collection first": {template, ownOff},
		"disabled collection last":  {ownOff, template},
	} {
		t.Run(order, func(t *testing.T) {
			spec := spectypes.Spec{Index: "TEST", Enabled: true, ApiCollections: collections}
			_, serverApis, _, _, _, _ := getServiceApis(spec, spectypes.APIInterfaceJsonRPC)
			for _, path := range []string{"", "/C/rpc"} {
				apiCont, ok := serverApis[ApiKey{Name: "debug_getRawBlock", ConnectionType: http.MethodPost, InternalPath: path}]
				require.True(t, ok, path)
				require.Same(t, ownOff.Apis[0], apiCont.api, path)
			}
		})
	}
}

// REST keys its table by path template and matches per request: a route that only a disabled
// collection declares is refused, literal or templated, and a template that an enabled collection
// also declares is served whichever loads first.
func TestDisabledCollection_Rest(t *testing.T) {
	restCollection := func(enabled bool, addon string, names ...string) *spectypes.ApiCollection {
		apiCollection := &spectypes.ApiCollection{
			Enabled:        enabled,
			CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceRest, Type: http.MethodGet, AddOn: addon},
		}
		for _, name := range names {
			apiCollection.Apis = append(apiCollection.Apis, &spectypes.Api{Name: name, Enabled: true})
		}
		return apiCollection
	}
	base := restCollection(true, "", "/status", "/tx/{hash}")
	off := restCollection(false, "debug", "/debug/vars", "/blocks/{height}", "/tx/{id}")
	for name, collections := range map[string][]*spectypes.ApiCollection{
		"disabled first": {off, base},
		"enabled first":  {base, off},
	} {
		t.Run(name, func(t *testing.T) {
			parser, err := NewRestChainParser()
			require.NoError(t, err)
			parser.SetSpec(spectypes.Spec{Index: "TEST", Enabled: true, ApiCollections: collections})

			for _, path := range []string{"/debug/vars", "/blocks/42"} {
				_, err = parser.getSupportedApi(path, http.MethodGet)
				require.ErrorContains(t, err, "api is disabled", path)
			}
			apiCont, err := parser.getSupportedApi("/tx/0xabc", http.MethodGet)
			require.NoError(t, err)
			require.Equal(t, "/tx/{hash}", apiCont.api.Name)
			apiCont, err = parser.getSupportedApi("/status", http.MethodGet)
			require.NoError(t, err)
			require.Equal(t, "/status", apiCont.api.Name)
			apiCont, err = parser.getSupportedApi("/undeclared", http.MethodGet)
			require.NoError(t, err)
			require.Equal(t, DefaultApiName+"/undeclared", apiCont.api.Name)
		})
	}
}

// Every interface builds its table through getServiceApis, so each one refuses a method that only
// a disabled collection declares, serves an enabled one, and still relays an undeclared one as a
// Default- api.
func TestDisabledCollection_EveryInterface(t *testing.T) {
	interfaces := []string{spectypes.APIInterfaceGrpc, spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceRest, spectypes.APIInterfaceTendermintRPC, spectypes.APIInterfaceGraphQL}
	for _, tc := range chainParserCases() {
		t.Run(tc.name, func(t *testing.T) {
			require.Contains(t, interfaces, tc.name, "the case names its api interface")
			collection := func(enabled bool, addon string, api *spectypes.Api) *spectypes.ApiCollection {
				return &spectypes.ApiCollection{
					Enabled:        enabled,
					CollectionData: spectypes.CollectionData{ApiInterface: tc.name, Type: connectionType_test, AddOn: addon},
					Apis:           []*spectypes.Api{api},
				}
			}
			spec := spectypes.Spec{Index: "TEST", Enabled: true, ApiCollections: []*spectypes.ApiCollection{
				collection(false, "off", &spectypes.Api{Name: "API2", Enabled: true}),
				collection(true, "", &spectypes.Api{Name: "API1", Enabled: true}),
			}}
			_, serverApis, _, _, _, _ := getServiceApis(spec, tc.name)

			_, err := tc.getSupportedApi(serverApis, "API2")
			require.ErrorContains(t, err, "api is disabled")
			apiCont, err := tc.getSupportedApi(serverApis, "API1")
			require.NoError(t, err)
			require.Equal(t, "API1", apiCont.api.Name)
			apiCont, err = tc.getSupportedApi(serverApis, "API3")
			require.NoError(t, err)
			require.Equal(t, DefaultApiName+"API3", apiCont.api.Name)
		})
	}
}

// The gRPC listener refuses a switched-off method before relaying it. A method that only a
// disabled collection declares now reads as switched off, not as one the spec does not list.
func TestDisabledCollection_GrpcMethodInSpec(t *testing.T) {
	grpcCollection := func(enabled bool, addon, method string) *spectypes.ApiCollection {
		return &spectypes.ApiCollection{
			Enabled:        enabled,
			CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceGrpc, AddOn: addon},
			Apis:           []*spectypes.Api{{Name: method, Enabled: true}},
		}
	}
	parser, err := NewGrpcChainParser()
	require.NoError(t, err)
	parser.SetSpec(spectypes.Spec{Index: "TEST", Enabled: true, ApiCollections: []*spectypes.ApiCollection{
		grpcCollection(false, "off", "example.off.v1.Query/Thing"),
		grpcCollection(true, "", "cosmos.bank.v1beta1.Query/Balance"),
	}})

	switchedOff, _ := parser.methodInSpec("example.off.v1.Query/Thing")
	require.True(t, switchedOff)
	switchedOff, _ = parser.methodInSpec("cosmos.bank.v1beta1.Query/Balance")
	require.False(t, switchedOff)
	switchedOff, _ = parser.methodInSpec("example.undeclared.v1.Query/Nothing")
	require.False(t, switchedOff)
}

// Nothing of a disabled collection loads but its apis: not its internal path, parse directives,
// verifications, headers, extensions or add-on, and it stays out of the collection map. Its apis
// are refused on the bare key and on the collection's own path.
func TestDisabledCollection_OnlyItsApisLoad(t *testing.T) {
	off := jsonrpcCollection("off", &spectypes.Api{Name: "off_method", Enabled: true})
	off.Enabled = false
	off.CollectionData.InternalPath = "/off"
	off.ParseDirectives = []*spectypes.ParseDirective{{FunctionTag: spectypes.FUNCTION_TAG_GET_BLOCKNUM, ApiName: "off_method"}}
	off.Verifications = []*spectypes.Verification{{
		Name:           "off-check",
		ParseDirective: &spectypes.ParseDirective{FunctionTag: spectypes.FUNCTION_TAG_VERIFICATION, ApiName: "off_method"},
		Values:         []*spectypes.ParseValue{{ExpectedValue: "1"}},
	}}
	off.Headers = []*spectypes.Header{{Name: "x-off", Kind: spectypes.Header_pass_both}}
	off.Extensions = []*spectypes.Extension{{Name: "off-extension"}}
	parser, err := NewJrpcChainParser()
	require.NoError(t, err)
	parser.SetSpec(spectypes.Spec{Index: "TEST", Enabled: true, ApiCollections: []*spectypes.ApiCollection{
		off,
		jsonrpcCollection("", &spectypes.Api{Name: "eth_chainId", Enabled: true}),
	}})

	for _, path := range []string{"", "/off"} {
		_, err = parser.getSupportedApi("off_method", http.MethodPost, path)
		require.ErrorContains(t, err, "api is disabled", path)
	}

	_, _, found := parser.GetParsingByTag(spectypes.FUNCTION_TAG_GET_BLOCKNUM)
	require.False(t, found, "parse directive")
	require.Empty(t, parser.verifications, "verifications")
	require.Empty(t, parser.headers, "headers")
	require.Empty(t, parser.ReplyHeaderDirectives(), "reply headers")
	require.False(t, parser.isAddon("off"), "add-on")
	require.False(t, parser.isExtension("off-extension"), "extension")
	require.False(t, parser.isValidInternalPath("/off"), "internal path")
	require.Equal(t, []string{""}, parser.GetAllInternalPaths())
	require.Len(t, parser.apiCollections, 1)
	_, ok := parser.apiCollections[CollectionKey{ConnectionType: http.MethodPost, InternalPath: "/off", Addon: "off"}]
	require.False(t, ok)
}

// The parser's refusal of a method the spec switches off names that method on every interface
// (DisabledMethodError), and is still common.APIDisabledError, which the listeners refuse as before.
// The router counts the refused request under that name (MAG-5250). On REST the name is the spec's
// path, not the one the caller wrote, so the label stays one of the spec's names.
func TestDisabledApi_TheRefusalNamesTheMethod(t *testing.T) {
	for _, tc := range chainParserCases() {
		t.Run(tc.name, func(t *testing.T) {
			spec := spectypes.Spec{Index: "TEST", Enabled: true, ApiCollections: []*spectypes.ApiCollection{{
				Enabled:        true,
				CollectionData: spectypes.CollectionData{ApiInterface: tc.name, Type: connectionType_test},
				Apis:           []*spectypes.Api{{Name: "API1", Enabled: true}, {Name: "API2", Enabled: false}},
			}}}
			_, serverApis, _, _, _, _ := getServiceApis(spec, tc.name)
			_, err := tc.getSupportedApi(serverApis, "API2")
			require.ErrorIs(t, err, common.APIDisabledError)
			require.ErrorContains(t, err, "api is disabled")
			var disabled *DisabledMethodError
			require.ErrorAs(t, err, &disabled)
			require.Equal(t, "API2", disabled.Method)
		})
	}
	t.Run("rest, a path the spec writes with a placeholder", func(t *testing.T) {
		parser, err := NewRestChainParser()
		require.NoError(t, err)
		parser.SetSpec(spectypes.Spec{Index: "TEST", Enabled: true, ApiCollections: []*spectypes.ApiCollection{{
			Enabled:        true,
			CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceRest, Type: http.MethodGet},
			Apis:           []*spectypes.Api{{Name: "/tx/{hash}", Enabled: false}},
		}}})
		_, err = parser.getSupportedApi("/tx/0xabc", http.MethodGet)
		require.ErrorIs(t, err, common.APIDisabledError)
		var disabled *DisabledMethodError
		require.ErrorAs(t, err, &disabled)
		require.Equal(t, "/tx/{hash}", disabled.Method)
	})
}
