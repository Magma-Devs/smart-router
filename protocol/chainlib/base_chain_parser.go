package chainlib

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	epochstorage "github.com/magma-Devs/smart-router/types/epoch"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/sliceutil"
)

var (
	// SkipWebsocketVerificationDefault seeds every parser built by NewChainParser and
	// is bound to --skip-websocket-verification. It is written once during flag parsing,
	// before any parser or goroutine exists, and is read-only from then on. Nothing reads
	// it at the point of use: a caller that needs another answer for one parser sets it
	// there (SetSkipWebsocketVerification), as the `health` command does per provider.
	SkipWebsocketVerificationDefault = false

	// SkipAllVerifications is the process-wide off switch behind --skip-all-verifications.
	// Read through chainlib.skipVerification, so it suppresses the latest-block probe as well
	// as the verifications themselves. Bound by the rpcsmartrouter command only — the health
	// command deliberately does not expose it, since reporting verification results is its job.
	SkipAllVerifications = false

	DefaultApiName = "Default-"
)

type PolicyInf interface {
	GetSupportedAddons(specID string) (addons []string, err error)
	GetSupportedExtensions(specID string) (extensions []epochstorage.EndpointService, err error)
}

type InternalPath struct {
	Path           string
	Enabled        bool
	ApiInterface   string
	ConnectionType string
	Addon          string
	// ServesRoot: this path's base collection answers every non-subscription
	// api of the root base collection, so a url pinned here can stand in for a
	// root url (STRK's /rpc/v0_x and its root both inherit HTTP-ONLY).
	ServesRoot bool
}

type BaseChainParser struct {
	internalPaths  map[string]InternalPath
	taggedApis     map[spectypes.FUNCTION_TAG]TaggedContainer
	spec           spectypes.Spec
	rwLock         sync.RWMutex
	serverApis     map[ApiKey]ApiContainer
	apiCollections map[CollectionKey]*spectypes.ApiCollection
	headers        map[ApiKey]*spectypes.Header
	// replyHeaders is every header directive of this parser's API interface that passes in
	// the reply direction (HeaderPassesOnReply), across all of the interface's enabled
	// collections, deduplicated by name in spec order. Built by Construct, read by
	// ReplyHeaderDirectives. Per interface rather than per collection because a chain's
	// reply headers describe the node, not the route: Aptos declares its ledger-state
	// headers on the GET collection and its nodes send them on POST too (MAG-3104).
	replyHeaders      []*spectypes.Header
	verifications     map[VerificationKey]map[string][]VerificationContainer // map[VerificationKey]map[InternalPath][]VerificationContainer
	allowedAddons     map[string]bool
	allowedExtensions map[string]struct{}
	extensionParser   extensionslib.ExtensionParser

	// skipWebsocketVerification is this parser's own answer to "should verifications be
	// augmented with the websocket extension, and should the router enforce ws support".
	// Seeded from SkipWebsocketVerificationDefault; overridden per-endpoint by callers
	// that probe several endpoints concurrently. Guarded by rwLock like every other
	// mutable field here.
	skipWebsocketVerification bool

	// family is the error-registry family of spec, resolved by Construct so that classifying each
	// parsed message reads it without taking rwLock. nil until a spec is set.
	family atomic.Pointer[common.ChainFamily]
}

// SkipWebsocketVerification reports whether this parser's endpoint opts out of
// websocket augmentation and enforcement.
func (bcp *BaseChainParser) SkipWebsocketVerification() bool {
	bcp.rwLock.RLock()
	defer bcp.rwLock.RUnlock()
	return bcp.skipWebsocketVerification
}

// chainFamily is the error-registry family of the spec this parser serves, ChainFamilyUnknown before
// a spec is set (the zero ChainFamily is EVM, so an unset parser must not read as zero).
func (bcp *BaseChainParser) chainFamily() common.ChainFamily {
	if family := bcp.family.Load(); family != nil {
		return *family
	}
	return common.ChainFamilyUnknown
}

// SetSkipWebsocketVerification overrides the process default for this parser only.
// Callers probing multiple endpoints concurrently must build one parser per endpoint
// and set it here rather than reaching for the package-level default.
func (bcp *BaseChainParser) SetSkipWebsocketVerification(skip bool) {
	bcp.rwLock.Lock()
	defer bcp.rwLock.Unlock()
	bcp.skipWebsocketVerification = skip
}

// clientBodyHeaders are the request headers that describe the body the client authored.
// The REST interface forwards that body to the node byte-for-byte, so the client's own
// description of it is the correct one and is forwarded without a spec directive
// (MAG-2745). Before this, an undeclared content-type was dropped here and the hardcoded
// application/json default reached the node instead, so every REST chain whose node
// takes a non-JSON body needed a per-spec pass_send/pass_override to work at all.
//
// JSON-RPC and tendermint re-marshal the body the router sends, so application/json
// stays theirs; gRPC's content-type is transport-owned (see grpc.go). And only the
// methods that carry a body qualify: on a GET there is nothing to describe, and the
// header would only fragment the cache key, which hashes the forwarded metadata.
var clientBodyHeaders = map[string]struct{}{"content-type": {}}

// forwardsClientBodyHeader reports whether lowercase headerName is a client body header
// that is forwarded for this collection without a spec directive.
func forwardsClientBodyHeader(apiCollection *spectypes.ApiCollection, headerName string) bool {
	if apiCollection.CollectionData.ApiInterface != spectypes.APIInterfaceRest {
		return false
	}
	if !RestMethodCarriesBody(apiCollection.CollectionData.Type) {
		return false
	}
	_, ok := clientBodyHeaders[headerName]
	return ok
}

func (bcp *BaseChainParser) HandleHeaders(metadata []pairingtypes.Metadata, apiCollection *spectypes.ApiCollection, headersDirection spectypes.Header_HeaderType) (filteredHeaders []pairingtypes.Metadata, overwriteRequestedBlock string, ignoredMetadata []pairingtypes.Metadata) {
	bcp.rwLock.RLock()
	defer bcp.rwLock.RUnlock()
	if len(metadata) == 0 {
		return []pairingtypes.Metadata{}, "", []pairingtypes.Metadata{}
	}
	retMetadata := []pairingtypes.Metadata{}
	for _, header := range metadata {
		headerName := strings.ToLower(header.Name)
		apiKey := ApiKey{Name: headerName, ConnectionType: apiCollection.CollectionData.Type}
		headerDirective, ok := bcp.headers[apiKey]
		if !ok {
			// Undeclared. A client body header on a REST body is forwarded anyway; a spec
			// that declares the name keeps its exact say, and a pass_override or
			// pass_nullify is appended below and so wins when the request reaches the wire.
			if headersDirection == spectypes.Header_pass_send && header.Value != "" && forwardsClientBodyHeader(apiCollection, headerName) {
				retMetadata = append(retMetadata, header)
			}
			continue
		}
		if headerDirective.Kind == headersDirection || headerDirective.Kind == spectypes.Header_pass_both {
			retMetadata = append(retMetadata, header)
			if headerDirective.FunctionTag == spectypes.FUNCTION_TAG_SET_LATEST_IN_METADATA {
				// This header names the block the request asks for. A height of 0 names none: the
				// node answers from its latest block, as it does without the header, so the request
				// is read as one without it (MAG-6712).
				overwriteRequestedBlock = header.Value
				if height, err := strconv.ParseInt(header.Value, 10, 64); err == nil && height == 0 {
					overwriteRequestedBlock = ""
				}
			}
		}
	}

	// iterate over the headers defined in spec file to handle any nullified headers
	for _, bcpHeader := range bcp.headers {
		// handle nullified headers
		if bcpHeader.Kind == spectypes.Header_pass_nullify {
			retMetadata = append(retMetadata, pairingtypes.Metadata{Name: bcpHeader.Name, Value: ""})
		}

		if bcpHeader.Kind == spectypes.Header_pass_override {
			retMetadata = append(retMetadata, pairingtypes.Metadata{Name: bcpHeader.Name, Value: bcpHeader.Value})
		}
	}

	return retMetadata, overwriteRequestedBlock, ignoredMetadata
}

func (bcp *BaseChainParser) isAddon(addon string) bool {
	_, ok := bcp.allowedAddons[addon]
	return ok
}

func (bcp *BaseChainParser) isExtension(extension string) bool {
	_, ok := bcp.allowedExtensions[extension]
	return ok
}

func (bcp *BaseChainParser) BuildMapFromPolicyQuery(policy PolicyInf, chainId string, apiInterface string) (map[string]struct{}, error) {
	addons, err := policy.GetSupportedAddons(chainId)
	if err != nil {
		return nil, err
	}
	extensions, err := policy.GetSupportedExtensions(chainId)
	if err != nil {
		return nil, err
	}
	services := make(map[string]struct{})
	for _, addon := range addons {
		services[addon] = struct{}{}
	}
	for _, policyExtension := range extensions {
		// store only relevant apiInterface extensions; empty ApiInterface matches all
		if policyExtension.ApiInterface == "" || policyExtension.ApiInterface == apiInterface {
			services[policyExtension.Extension] = struct{}{}
		}
	}
	return services, nil
}

func (bcp *BaseChainParser) SetPolicyFromAddonAndExtensionMap(policyInformation map[string]struct{}) {
	bcp.rwLock.Lock()
	defer bcp.rwLock.Unlock()
	// reset the current one in case we configured it previously
	configuredExtensions := make(map[extensionslib.ExtensionKey]*spectypes.Extension)
	for collectionKey, apiCollection := range bcp.apiCollections {
		// manage extensions
		for _, extension := range apiCollection.Extensions {
			if extension.Name == "" {
				// skip empty extensions
				continue
			}
			if _, ok := policyInformation[extension.Name]; ok {
				extensionKey := extensionslib.ExtensionKey{
					Extension:      extension.Name,
					ConnectionType: apiCollection.CollectionData.ApiInterface,
					InternalPath:   collectionKey.InternalPath,
					Addon:          collectionKey.Addon,
				}
				configuredExtensions[extensionKey] = extension
			}
		}
	}
	bcp.extensionParser.SetConfiguredExtensions(configuredExtensions)
	// manage allowed addons
	for addon := range bcp.allowedAddons {
		_, bcp.allowedAddons[addon] = policyInformation[addon]
	}
}

// policy information contains all configured services (extensions and addons) allowed to be used by the consumer
func (bcp *BaseChainParser) SetPolicy(policy PolicyInf, chainId string, apiInterface string) error {
	policyInformation, err := bcp.BuildMapFromPolicyQuery(policy, chainId, apiInterface)
	if err != nil {
		return err
	}
	bcp.SetPolicyFromAddonAndExtensionMap(policyInformation)
	return nil
}

// this function errors if it meets a value that is neither a n addon or an extension
func (bcp *BaseChainParser) SeparateAddonsExtensions(ctx context.Context, supported []string) (addons, extensions []string, err error) {
	checked := map[string]struct{}{}
	for _, supportedToCheck := range supported {
		// ignore repeated occurrences
		if _, ok := checked[supportedToCheck]; ok {
			continue
		}
		checked[supportedToCheck] = struct{}{}

		if bcp.isAddon(supportedToCheck) {
			addons = append(addons, supportedToCheck)
		} else if supportedToCheck == "" {
			continue
		} else {
			isExtensionResult := bcp.isExtension(supportedToCheck)
			isWebSocket := supportedToCheck == WebSocketExtension

			if isExtensionResult || isWebSocket {
				extensions = append(extensions, supportedToCheck)
				continue
			}
			// Neither is an error, but not one to log here, on every call: the caller decides
			// what it costs (MAG-5731). Verification warns about a node url's name once per
			// pass ("ignoring a node url add-on this spec does not define"), and the url
			// serves without it. The relay-time extension-override header logs a name it
			// drops at debug. Other callers return the error.
			err = utils.FormatErrorSilent("invalid supported to check, is neither an addon or an extension", err,
				utils.Attribute{Key: "spec", Value: bcp.spec.Index},
				utils.Attribute{Key: "supported", Value: supportedToCheck})
		}
	}
	if err != nil {
		return addons, extensions, &VerificationFailure{Check: CheckUnsupportedAddon, Err: err}
	}
	return addons, extensions, nil
}

// gets all verifications for an endpoint supporting multiple addons and extensions
func (bcp *BaseChainParser) GetVerifications(supported []string, internalPath string, apiInterface string) (retVerifications []VerificationContainer, err error) {
	// addons will contains extensions and addons,
	// extensions must exist in all verifications, addons must be split because they are separated
	addons, extensions, err := bcp.SeparateAddonsExtensions(context.Background(), supported)
	if err != nil {
		return nil, err
	}
	if len(extensions) == 0 {
		extensions = []string{""}
	}
	addons = append(addons, "") // always add the empty addon

	for _, addon := range addons {
		for _, extension := range extensions {
			verificationKey := VerificationKey{
				Extension: extension,
				Addon:     addon,
			}
			collectionVerifications, ok := bcp.verifications[verificationKey]
			if ok {
				if verifications, ok := collectionVerifications[internalPath]; ok {
					retVerifications = append(retVerifications, verifications...)
				}
			}
		}
	}
	return retVerifications, nil
}

func (bcp *BaseChainParser) Construct(spec spectypes.Spec, internalPaths map[string]InternalPath, taggedApis map[spectypes.FUNCTION_TAG]TaggedContainer,
	serverApis map[ApiKey]ApiContainer, apiCollections map[CollectionKey]*spectypes.ApiCollection, headers map[ApiKey]*spectypes.Header,
	verifications map[VerificationKey]map[string][]VerificationContainer,
) {
	bcp.spec = spec
	family := common.GetChainFamilyOrDefault(spec.Index)
	bcp.family.Store(&family)
	bcp.internalPaths = internalPaths
	bcp.serverApis = serverApis
	bcp.taggedApis = taggedApis
	bcp.headers = headers
	bcp.replyHeaders = replyHeaderDirectives(spec, apiCollections)
	bcp.apiCollections = apiCollections
	bcp.verifications = verifications
	allowedAddons := map[string]bool{}
	allowedExtensions := map[string]struct{}{}
	for _, apiCollection := range apiCollections {
		for _, extension := range apiCollection.Extensions {
			allowedExtensions[extension.Name] = struct{}{}
		}
		// if addon was already existing (happens on spec update), use the existing policy, otherwise set it to false by default
		allowedAddons[apiCollection.CollectionData.AddOn] = bcp.allowedAddons[apiCollection.CollectionData.AddOn]
	}
	bcp.allowedAddons = allowedAddons
	bcp.allowedExtensions = allowedExtensions
	bcp.extensionParser = extensionslib.NewExtensionParser(bcp.extensionParser.GetConfiguredExtensions())
}

func (bcp *BaseChainParser) GetParsingByTag(tag spectypes.FUNCTION_TAG) (parsing *spectypes.ParseDirective, apiCollection *spectypes.ApiCollection, existed bool) {
	bcp.rwLock.RLock()
	defer bcp.rwLock.RUnlock()

	val, ok := bcp.taggedApis[tag]
	if !ok {
		return nil, nil, false
	}
	return val.Parsing, val.ApiCollection, ok
}

// GetParsingByTagForCollection resolves a tagged parse directive for ONE node
// url — the collections it declares (addons) at the path it serves
// (internalPath) — instead of GetParsingByTag's single, spec-wide answer.
//
// Resolution order:
//
//  1. If no enabled collection anywhere declares the tag, it is absent: taggedApis
//     is populated from every enabled collection, so nothing below could find it.
//  2. The add-on collections the url declares, at the url's path, in the node's
//     own order (MAG-3296). A spec whose add-on is a DISJOINT api surface rather
//     than a superset of the base one — Acala serves Substrate in the base
//     collection and EVM in an `evm` add-on — needs its EVM-only node probed with
//     the `evm` collection's directive; the base one gets -32601 and, on the
//     admission path, costs the provider its place outright.
//  3. A url that serves ONLY its add-ons (allowBaseFallback false, the caller's
//     ServesBaseCollection()) is refused rather than handed a base directive the
//     operator said the node cannot answer.
//  4. The base collection at the url's OWN path. A spec that serves two api
//     surfaces on two internal paths declares a head directive on each — TON:
//     /getMasterchainInfo on /v2, /masterchainInfo on /v3 — and the one a url can
//     answer is the one on its path, not the first one in the file. Before this
//     step existed a /v3 url with no add-ons fell straight to step 5, its per-url
//     ChainTracker asked the v3 base for a v2 route, and it never started
//     (MAG-4105, 2026-10-03): the consistency gate was off on the whole chain.
//  5. The first collection in spec-file order to declare the tag — GetParsingByTag's
//     answer — for a path whose own collection does not declare it, and for the
//     root of a spec written base-first.
//
// Add-ons are tried in the order the node declares them, so a node's own
// preference decides between two collections that both carry the tag. Every
// lookup is keyed on apiCollections rather than a scan of it: the map would
// iterate randomly, and two polls of one url reading the head from different
// collections surfaces as an endpoint whose tip flaps.
//
// Steps 2 and 4 key the url's collections on the first-declared answer's
// connection type. Nothing enforces that a tag is served over the same transport
// on every path: a path that declares the tag only under a different verb is
// unfindable here and falls through to step 5 silently. No spec in the catalog
// has that shape today; it is a known gap, not a guarantee.
//
// `addons` may contain extension names too (callers pass NodeUrl.Addons, which
// mixes both). An extension name matches no collection's AddOn, so it is skipped
// rather than needing to be separated out first.
func (bcp *BaseChainParser) GetParsingByTagForCollection(tag spectypes.FUNCTION_TAG, addons []string, internalPath string, allowBaseFallback bool) (parsing *spectypes.ParseDirective, apiCollection *spectypes.ApiCollection, existed bool) {
	bcp.rwLock.RLock()
	defer bcp.rwLock.RUnlock()

	// `tagged`, not `base`: taggedApis is first-wins in SPEC-FILE order, so for a
	// spec that lists an add-on collection before the base one this entry is the
	// add-on's. The name must not assert an invariant the map does not enforce.
	tagged, taggedExisted := bcp.taggedApis[tag]
	if !taggedExisted {
		return nil, nil, false
	}
	key := CollectionKey{ConnectionType: tagged.ApiCollection.CollectionData.Type, InternalPath: internalPath}

	for _, addon := range addons {
		if addon == "" {
			continue // the base collection, resolved below
		}
		key.Addon = addon
		if directive, collection, ok := bcp.directiveFromCollectionLocked(key, tag); ok {
			return directive, collection, true
		}
	}

	if !allowBaseFallback {
		// The url serves only its add-on collections, and none of them declares
		// this tag. Every base collection — the one at its own path included — is
		// the very probe standalone-addons opted out of, so fail loudly rather than
		// reinstate it quietly. A url with no add-ons never arrives here with
		// false: both ServesBaseCollection implementations answer true for it, and
		// the router downgrades standalone-addons on a url that declares no add-on
		// collection.
		return nil, nil, false
	}

	key.Addon = ""
	if directive, collection, ok := bcp.directiveFromCollectionLocked(key, tag); ok {
		return directive, collection, true
	}

	return tagged.Parsing, tagged.ApiCollection, true
}

// directiveFromCollectionLocked is the keyed read steps 2 and 4 of
// GetParsingByTagForCollection share: the directive one exact collection declares
// for a tag, or false when the collection is absent or declares none. The caller
// holds rwLock. The Enabled check is defensive — getServiceApis never inserts a
// disabled collection, so only a hand-built map can reach it — and is kept so the
// lookup can never hand out a directive the spec switched off.
func (bcp *BaseChainParser) directiveFromCollectionLocked(key CollectionKey, tag spectypes.FUNCTION_TAG) (*spectypes.ParseDirective, *spectypes.ApiCollection, bool) {
	collection, ok := bcp.apiCollections[key]
	if !ok || !collection.Enabled {
		return nil, nil, false
	}
	directive := findParseDirectiveByTag(collection, tag)
	if directive == nil {
		return nil, nil, false
	}
	return directive, collection, true
}

func (bcp *BaseChainParser) IsTagInCollection(tag spectypes.FUNCTION_TAG, collectionKey CollectionKey) bool {
	bcp.rwLock.RLock()
	defer bcp.rwLock.RUnlock()

	apiCollection, ok := bcp.apiCollections[collectionKey]
	return ok && slices.ContainsFunc(apiCollection.ParseDirectives, func(elem *spectypes.ParseDirective) bool {
		return elem.FunctionTag == tag
	})
}

func (bcp *BaseChainParser) GetAllInternalPaths() []string {
	bcp.rwLock.RLock()
	defer bcp.rwLock.RUnlock()
	return sliceutil.Map(slices.Collect(maps.Values(bcp.internalPaths)), func(internalPath InternalPath) string {
		return internalPath.Path
	})
}

func (bcp *BaseChainParser) IsInternalPathEnabled(internalPath string, apiInterface string, addon string) bool {
	bcp.rwLock.RLock()
	defer bcp.rwLock.RUnlock()
	internalPathObj, ok := bcp.internalPaths[internalPath]
	return ok && internalPathObj.Enabled && internalPathObj.ApiInterface == apiInterface && internalPathObj.Addon == addon
}

// ServesRootCollection reports whether a url pinned to internalPath can stand
// in for the spec's root url. See InternalPath.ServesRoot.
func (bcp *BaseChainParser) ServesRootCollection(internalPath string) bool {
	bcp.rwLock.RLock()
	defer bcp.rwLock.RUnlock()
	internalPathObj, ok := bcp.internalPaths[internalPath]
	return ok && internalPath != "" && internalPathObj.ServesRoot
}

func (bcp *BaseChainParser) ExtensionParsing(addon string, parsedMessageArg *baseChainMessageContainer, extensionInfo extensionslib.ExtensionInfo) {
	// Only emit archive debug traces for user relays (LatestBlock > 0), not internal chain tracker polls
	debugLog := extensionInfo.LatestBlock > 0
	if debugLog {
		utils.FormatTrace("[Archive Debug] ExtensionParsing called", utils.LogAttr("addon", addon), utils.LogAttr("extensionInfo", extensionInfo))
	}
	if extensionInfo.ExtensionOverride == nil {
		if debugLog {
			utils.FormatTrace("[Archive Debug] Using extensionParsingInner", utils.LogAttr("latestBlock", extensionInfo.LatestBlock))
		}
		bcp.extensionParsingInner(addon, parsedMessageArg, extensionInfo.LatestBlock)
	} else {
		if debugLog {
			utils.FormatTrace("[Archive Debug] Using OverrideExtensions", utils.LogAttr("extensionOverride", extensionInfo.ExtensionOverride))
		}
		parsedMessageArg.OverrideExtensions(extensionInfo.ExtensionOverride, &bcp.extensionParser)
	}
	if extensionInfo.AdditionalExtensions != nil {
		if debugLog {
			utils.FormatTrace("[Archive Debug] Using AdditionalExtensions", utils.LogAttr("additionalExtensions", extensionInfo.AdditionalExtensions))
		}
		parsedMessageArg.OverrideExtensions(extensionInfo.AdditionalExtensions, &bcp.extensionParser)
	}
	// An override says what the request takes, so the router adds nothing to it: a request with
	// router-extension: none keeps none (MAG-6713).
	if extensionInfo.RouterExtensions != nil && extensionInfo.ExtensionOverride == nil {
		parsedMessageArg.addRouterExtensions(extensionInfo.RouterExtensions, &bcp.extensionParser)
	}
}

func (bcp *BaseChainParser) extensionParsingInner(addon string, parsedMessageArg *baseChainMessageContainer, latestBlock uint64) {
	bcp.rwLock.RLock()
	defer bcp.rwLock.RUnlock()
	bcp.extensionParser.ExtensionParsing(addon, parsedMessageArg, latestBlock)
}

func (apip *BaseChainParser) defaultApiContainer(apiKey ApiKey) (*ApiContainer, error) {
	// Guard that the GrpcChainParser instance exists
	if apip == nil {
		return nil, errors.New("ChainParser not defined")
	}
	utils.FormatDebug("api not supported", utils.Attribute{Key: "apiKey", Value: apiKey})
	apiCont := &ApiContainer{
		api: &spectypes.Api{
			Enabled:      true,
			Name:         DefaultApiName + apiKey.Name, // do not change this name
			ComputeUnits: 20,                           // set 20 compute units by default
			Category: spectypes.SpecCategory{
				Deterministic: true,
			},
			BlockParsing: spectypes.BlockParser{
				ParserFunc: spectypes.PARSER_FUNC_DEFAULT,
				ParserArg:  []string{spectypes.ParserArgLatest},
			},
			TimeoutMs: 0,
			Parsers:   []spectypes.GenericParser{},
		},
		collectionKey: CollectionKey{
			ConnectionType: apiKey.ConnectionType,
			InternalPath:   apiKey.InternalPath,
			Addon:          "",
		},
	}

	return apiCont, nil
}

// DisabledMethodError is the parser's refusal of a request for a method the chain spec lists but
// switches off (enabled: false), on every interface that parses one. Method is the spec entry's
// name, one of a bounded set, and Err the refusal it wraps (common.APIDisabledError), word for word.
// The router counts the refused request under Method on smartrouter_requests_outcome_total, as it
// counts a gRPC call its gate refuses for a listed method (RejectedCallError), not as unparsed
// (MAG-5250). A batch the parser refuses for one such element names that element.
type DisabledMethodError struct {
	Method string
	Err    error
}

func (e *DisabledMethodError) Error() string { return e.Err.Error() }

func (e *DisabledMethodError) Unwrap() error { return e.Err }

// getSupportedApi fetches service api from spec by name
func (apip *BaseChainParser) getSupportedApi(apiKey ApiKey) (*ApiContainer, error) {
	// Guard that the GrpcChainParser instance exists
	if apip == nil {
		return nil, errors.New("ChainParser not defined")
	}

	// Acquire read lock
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()

	// Fetch server api by name
	apiCont, ok := apip.serverApis[apiKey]

	// Return an api container does not exist, return a default one
	if !ok {
		return apip.defaultApiContainer(apiKey)
	}

	// Return an error if api is disabled: common.APIDisabledError, which the JSON-RPC and Tendermint
	// RPC listeners refuse with 400 and REQUEST_REFUSED (MAG-5247), naming the method it switches off
	// (DisabledMethodError).
	if !apiCont.api.Enabled {
		return nil, &DisabledMethodError{
			Method: apiCont.api.Name,
			Err:    utils.FormatLog("api is disabled", common.APIDisabledError, []utils.Attribute{{Key: "apiKey", Value: apiKey}}, utils.LOG_INFO),
		}
	}

	return &apiCont, nil
}

// specEntry returns the spec's own entry for apiKey and the collection it came from, switched off
// or not, and logs nothing. ok is false when the spec does not list it. An entry that only a
// disabled collection declares comes back switched off with a nil collection, since that
// collection is not served.
func (apip *BaseChainParser) specEntry(apiKey ApiKey) (api *spectypes.Api, collection *spectypes.ApiCollection, ok bool) {
	if apip == nil {
		return nil, nil, false
	}
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()
	apiCont, ok := apip.serverApis[apiKey]
	if !ok || apiCont.api == nil {
		return nil, nil, false
	}
	return apiCont.api, apip.apiCollections[apiCont.collectionKey], true
}

// ApiHasStatefulCategory reports whether any supported API named `name` is a write / stateful method
// (Category.Stateful == CONSISTENCY_SELECT_ALL_PROVIDERS). Used by the cross-validation policy guard to
// reject an enabled per-method CV policy on a write method, where cross-validating the response is a
// no-op (the response is a deterministic acknowledgement, not an observation of chain state).
func (apip *BaseChainParser) ApiHasStatefulCategory(name string) bool {
	if apip == nil {
		return false
	}
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()
	for apiKey, apiCont := range apip.serverApis {
		if apiKey.Name == name && apiCont.api != nil && apiCont.api.Enabled && apiCont.api.Category.Stateful == common.CONSISTENCY_SELECT_ALL_PROVIDERS {
			return true
		}
	}
	return false
}

// ApiNameDefined reports whether the spec serves an enabled API with exactly this name on this parser's
// interface, in any collection (add-ons included). It compares the API's own name, which is what a
// request resolves to (GetApi().GetName()); a REST key is a regex built from the path template, so the key
// would not match the name an operator writes. Used by the cross-validation startup guard to reject a
// per-method policy that no request can ever select by that name.
//
// It answers by name alone: ConnectionType and InternalPath, which a request's lookup also keys on, are
// not consulted, so a defined name is necessary for a policy to apply and not proof that it will. Two
// REST templates that differ only in a placeholder's name compile to one regex and share one slot in
// serverApis, so only the last one loaded is defined; ApiNamesLike names the survivor.
func (apip *BaseChainParser) ApiNameDefined(name string) bool {
	if apip == nil {
		return false
	}
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()
	for _, apiCont := range apip.serverApis {
		if apiCont.api != nil && apiCont.api.Enabled && apiCont.api.Name == name {
			return true
		}
	}
	return false
}

// ApiNamesLike returns, sorted, the names of the enabled APIs on this parser's interface that differ from
// name only by letter case or by the spelling of a REST placeholder ({address_bytes} against
// {address_string}), and are not name itself. It is the hint the cross-validation method guard gives an
// operator whose policy names a method the spec serves under no such name: the operator copied the
// name out of the spec, and this is the name a request actually resolves to. Like ApiNameDefined it
// ignores ConnectionType and InternalPath.
func (apip *BaseChainParser) ApiNamesLike(name string) []string {
	if apip == nil {
		return nil
	}
	shapeOf := func(apiName string) string {
		return strings.ToLower(restPlaceholderRegex.ReplaceAllString(apiName, "{}"))
	}
	wanted := shapeOf(name)
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()
	seen := map[string]struct{}{}
	var like []string
	for _, apiCont := range apip.serverApis {
		if apiCont.api == nil || !apiCont.api.Enabled || apiCont.api.Name == name || shapeOf(apiCont.api.Name) != wanted {
			continue
		}
		if _, dup := seen[apiCont.api.Name]; dup {
			continue
		}
		seen[apiCont.api.Name] = struct{}{}
		like = append(like, apiCont.api.Name)
	}
	sort.Strings(like)
	return like
}

// baseCollectionPaths is the internal paths the spec's enabled base collections (no add-on) serve
// requests of connectionType on, sorted, the root written "/": the paths a request the router could
// not place on a collection can be sent to (JSONRPCPathNotServedError).
func (apip *BaseChainParser) baseCollectionPaths(connectionType string) []string {
	if apip == nil {
		return nil
	}
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()
	var paths []string
	for key := range apip.apiCollections {
		if key.ConnectionType != connectionType || key.Addon != "" {
			continue
		}
		path := key.InternalPath
		if path == "" {
			path = "/"
		}
		paths = append(paths, path)
	}
	sort.Strings(paths)
	return paths
}

// hasRootBaseCollection reports whether an enabled base collection (no add-on) serves requests of
// connectionType on the root, as it does on every spec but those whose collections all sit on
// internal paths.
func (apip *BaseChainParser) hasRootBaseCollection(connectionType string) bool {
	if apip == nil {
		return false
	}
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()
	_, ok := apip.apiCollections[CollectionKey{ConnectionType: connectionType}]
	return ok
}

func (apip *BaseChainParser) isValidInternalPath(path string) bool {
	if apip == nil || len(apip.internalPaths) == 0 {
		return false
	}

	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()
	_, ok := apip.internalPaths[path]
	return ok
}

// getSupportedApi fetches service api from spec by name
func (apip *BaseChainParser) getApiCollection(connectionType, internalPath, addon string) (*spectypes.ApiCollection, error) {
	// Guard that the GrpcChainParser instance exists
	if apip == nil {
		return nil, errors.New("ChainParser not defined")
	}

	// Acquire read lock
	apip.rwLock.RLock()
	defer apip.rwLock.RUnlock()

	// Fetch server api by name
	api, ok := apip.apiCollections[CollectionKey{
		ConnectionType: connectionType,
		InternalPath:   internalPath,
		Addon:          addon,
	}]

	// Return an error if spec does not exist
	if !ok {
		utils.FormatDebug("api not supported", utils.Attribute{Key: "connectionType", Value: connectionType})
		return nil, common.APINotSupportedError
	}

	// Return an error if api is disabled
	if !api.Enabled {
		return nil, utils.FormatError("api is disabled", nil, utils.Attribute{Key: "connectionType", Value: connectionType})
	}

	return api, nil
}

// findParseDirectiveByTag returns a collection's own directive for a tag, or nil
// when it declares none. GetParsingByTagForCollection reads a url's add-on and
// base collections through it, and getServiceApis uses it to resolve what a
// tag-referencing verification borrows, so it borrows from the collection it
// belongs to.
func findParseDirectiveByTag(apiCollection *spectypes.ApiCollection, tag spectypes.FUNCTION_TAG) *spectypes.ParseDirective {
	for _, directive := range apiCollection.ParseDirectives {
		if directive.FunctionTag == tag {
			return directive
		}
	}
	return nil
}

// replyHeaderDirectives collects the reply-direction header directives of the collections
// in apiCollections (this interface's enabled ones), walking spec.ApiCollections so the
// order is the spec's and not a map's. The first directive for a name wins; names compare
// case-insensitively because HTTP canonicalises and gRPC lowercases.
func replyHeaderDirectives(spec spectypes.Spec, apiCollections map[CollectionKey]*spectypes.ApiCollection) []*spectypes.Header {
	if len(apiCollections) == 0 {
		return nil
	}
	indexed := make(map[*spectypes.ApiCollection]struct{}, len(apiCollections))
	for _, apiCollection := range apiCollections {
		indexed[apiCollection] = struct{}{}
	}
	seen := map[string]struct{}{}
	var directives []*spectypes.Header
	for _, apiCollection := range spec.ApiCollections {
		if _, ok := indexed[apiCollection]; !ok {
			continue
		}
		for _, header := range apiCollection.Headers {
			if header == nil || !common.HeaderPassesOnReply(header.Kind) {
				continue
			}
			key := strings.ToLower(header.Name)
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			directives = append(directives, header)
		}
	}
	return directives
}

// ReplyHeaderDirectives returns the reply-direction header directives of this parser's
// API interface, as built by Construct. The slice is shared: read it, do not modify it.
func (bcp *BaseChainParser) ReplyHeaderDirectives() []*spectypes.Header {
	bcp.rwLock.RLock()
	defer bcp.rwLock.RUnlock()
	return bcp.replyHeaders
}

// FinalityField returns the spec's finality field declaration (spectypes.Spec.FinalityField):
// the reply field by which a node says whether its answer is final and the value that means
// final, or two empty strings when the chain's spec names none. One implementation for every
// API interface, since the declaration is the chain's and not an interface's.
func (bcp *BaseChainParser) FinalityField() (path, finalValue string) {
	if bcp == nil {
		return "", ""
	}
	bcp.rwLock.RLock()
	defer bcp.rwLock.RUnlock()
	return bcp.spec.FinalityField()
}

// addServerApi stores apiContainer under key. An enabled api always replaces a disabled one
// and a disabled one never replaces an enabled one, so a method that one collection disables,
// or that a disabled collection declares, and another collection serves stays served whatever
// order the collections load in. Between two entries of the same kind, overwrite decides.
func addServerApi(serverApis map[ApiKey]ApiContainer, key ApiKey, apiContainer ApiContainer, overwrite bool) {
	if existing, ok := serverApis[key]; ok {
		if existing.api.Enabled != apiContainer.api.Enabled {
			if !apiContainer.api.Enabled {
				return
			}
		} else if !overwrite {
			return
		}
	}
	serverApis[key] = apiContainer
}

// addCollectionApi stores one api of a collection under every key a request can look it up
// by: on REST the pattern its path template compiles to; elsewhere its bare name, plus its name
// on the collection's internal path when the collection has one. addServerApi settles a key
// that two collections share, with overwrite for the keys the collection owns; the bare key
// of a collection on an internal path keeps whichever collection set it first.
func addCollectionApi(serverApis map[ApiKey]ApiContainer, api *spectypes.Api, collectionKey CollectionKey, rpcInterface string, overwrite bool) {
	if rpcInterface == spectypes.APIInterfaceRest {
		apiKey, apiContainer, err := newRestApiContainer(api, collectionKey)
		if err != nil {
			utils.FormatError("regex Compile api", err, utils.Attribute{Key: "apiName", Value: api.Name})
			return
		}
		addServerApi(serverApis, apiKey, apiContainer, overwrite)
		return
	}
	apiContainer := ApiContainer{
		api:           api,
		collectionKey: collectionKey,
	}
	bareKey := ApiKey{
		Name:           api.Name,
		ConnectionType: collectionKey.ConnectionType,
	}
	if collectionKey.InternalPath == "" {
		addServerApi(serverApis, bareKey, apiContainer, overwrite)
		return
	}
	// add another internal path entry so it can specifically be referenced
	addServerApi(serverApis, ApiKey{
		Name:           api.Name,
		ConnectionType: collectionKey.ConnectionType,
		InternalPath:   collectionKey.InternalPath,
	}, apiContainer, overwrite)
	// the bare key keeps whichever collection set it first
	addServerApi(serverApis, bareKey, apiContainer, false)
}

// addDisabledCollectionApis stores the apis of a collection the spec disables as disabled
// entries, under the keys addCollectionApi gives any api, so getSupportedApi refuses a method
// that only this collection declares. Before, the lookup missed it and relayed it as a
// Default- api (MAG-5931). getServiceApis calls it once every enabled collection is stored,
// and it never overwrites: it only fills keys that no enabled collection declares, so an
// entry an enabled collection made, served or switched off, stays exactly as it was.
//
// Each entry is a copy with Enabled false. The collection's own *Api is left alone: it is
// usually enabled and shared with the collection it was inherited from (TEMPO's disabled
// bundler collection holds ETH1's bundler apis), so switching it off in place would switch
// the method off there too.
func addDisabledCollectionApis(serverApis map[ApiKey]ApiContainer, apiCollection *spectypes.ApiCollection, rpcInterface string) {
	collectionKey := CollectionKey{
		ConnectionType: apiCollection.CollectionData.Type,
		InternalPath:   apiCollection.CollectionData.InternalPath,
		Addon:          apiCollection.CollectionData.AddOn,
	}
	for _, api := range apiCollection.Apis {
		disabled := *api
		disabled.Enabled = false
		addCollectionApi(serverApis, &disabled, collectionKey, rpcInterface, false)
	}
}

// dropDisabledSingleSegmentTwins removes a disabled REST api whose name is an enabled one's but for
// {name} where the enabled one has {name=**}. addServerApi keeps the enabled one of two apis on one
// key, and these two shared a key while {name=**} read as a single segment. They are two keys now
// (MAG-6218), and left in, the disabled one would win every one-segment path as the more specific
// name: Cosmos SDK 0.50 disables /ibc/apps/transfer/v1/denom_traces/{hash} beside the
// /ibc/apps/transfer/v1/denom_traces/{hash=**} it serves, so its chains would refuse
// /denom_traces/<hash>, which their nodes answer.
//
// The other way round needs nothing: a disabled {name=**} beside an enabled {name} is refused only for
// the paths {name} does not cover.
func dropDisabledSingleSegmentTwins(serverApis map[ApiKey]ApiContainer) {
	for apiKey, apiCont := range serverApis {
		// A container with no matcher is dropped by matchSpecApiByName; skip it here rather than panic.
		if !apiCont.api.Enabled || apiCont.restMatcher == nil || apiCont.restMatcher.multiSegment == 0 {
			continue
		}
		twinKey := apiKey
		twinKey.Name = restApiNameToRegex(strings.ReplaceAll(apiCont.api.Name, restMultiSegmentSuffix, "}"))
		if twin, ok := serverApis[twinKey]; ok && !twin.api.Enabled {
			delete(serverApis, twinKey)
		}
	}
}

func getServiceApis(
	spec spectypes.Spec,
	rpcInterface string,
) (
	retInternalPaths map[string]InternalPath,
	retServerApis map[ApiKey]ApiContainer,
	retTaggedApis map[spectypes.FUNCTION_TAG]TaggedContainer,
	retApiCollections map[CollectionKey]*spectypes.ApiCollection,
	retHeaders map[ApiKey]*spectypes.Header,
	retVerifications map[VerificationKey]map[string][]VerificationContainer,
) {
	retInternalPaths = map[string]InternalPath{}
	serverApis := map[ApiKey]ApiContainer{}
	taggedApis := map[spectypes.FUNCTION_TAG]TaggedContainer{}
	headers := map[ApiKey]*spectypes.Header{}
	apiCollections := map[CollectionKey]*spectypes.ApiCollection{}
	verifications := map[VerificationKey]map[string][]VerificationContainer{}
	baseApis := map[string]map[baseApiKey]struct{}{}
	subscriptionApis := map[string]struct{}{}
	if spec.Enabled {
		var disabledCollections []*spectypes.ApiCollection
		for _, apiCollection := range spec.ApiCollections {
			if apiCollection.CollectionData.ApiInterface != rpcInterface {
				continue
			}
			if !apiCollection.Enabled {
				// Not served: its internal path, parse directives, headers, verifications
				// and extensions are never loaded, and it stays out of apiCollections. Only
				// its apis are stored, below, once every enabled collection is in.
				disabledCollections = append(disabledCollections, apiCollection)
				continue
			}
			collectionKey := CollectionKey{
				ConnectionType: apiCollection.CollectionData.Type,
				InternalPath:   apiCollection.CollectionData.InternalPath,
				Addon:          apiCollection.CollectionData.AddOn,
			}

			// add as a valid internal path. A path's base collection owns its
			// entry: an add-on collection on the same path (ETH1's and STRK's
			// root debug/trace) must not replace it, or the entry describes the
			// add-on depending on collection order.
			if existing, ok := retInternalPaths[apiCollection.CollectionData.InternalPath]; !ok || existing.Addon != "" || apiCollection.CollectionData.AddOn == "" {
				retInternalPaths[apiCollection.CollectionData.InternalPath] = InternalPath{
					Path:           apiCollection.CollectionData.InternalPath,
					Enabled:        apiCollection.Enabled,
					ApiInterface:   apiCollection.CollectionData.ApiInterface,
					ConnectionType: apiCollection.CollectionData.Type,
					Addon:          apiCollection.CollectionData.AddOn,
				}
			}
			if apiCollection.CollectionData.AddOn == "" {
				collectBaseApis(baseApis, subscriptionApis, apiCollection)
			}

			for _, parsing := range apiCollection.ParseDirectives {
				// We do this because some specs may have multiple parse directives
				// with the same tag - SUBSCRIBE (like in Solana).
				//
				// Since the function tag is not used for handling the subscription flow,
				// we can ignore the extra parse directives and take only the first one. The
				// subscription flow is handled by the consumer websocket manager and the chain router
				// that uses the api collection to fetch the correct parse directive.
				//
				// The only place the SUBSCRIBE tag is checked against the taggedApis map is in the chain parser with GetParsingByTag.
				// But there, we're not interested in the parse directive, only if the tag is present.
				if _, ok := taggedApis[parsing.FunctionTag]; !ok {
					taggedApis[parsing.FunctionTag] = TaggedContainer{
						Parsing:       parsing,
						ApiCollection: apiCollection,
					}
				}
			}

			// Disabled apis are stored too, so a request for one finds it and getSupportedApi
			// refuses it. Skipping them made the lookup miss and fall through to
			// defaultApiContainer, which relays the method as a cacheable single-provider read
			// (MAG-4185). addServerApi keeps an enabled entry over a disabled one for the same key.
			for _, api := range apiCollection.Apis {
				addCollectionApi(serverApis, api, collectionKey, rpcInterface, true)
			}
			for _, header := range apiCollection.Headers {
				// Keyed lowercase: HandleHeaders lowercases the caller's header name before the
				// lookup, and header names are case-insensitive, so a spec that writes
				// "X-Block-Height" must match a caller's "x-block-height" (MAG-6299). The
				// directive itself keeps the spec's spelling.
				headers[ApiKey{
					Name:           strings.ToLower(header.Name),
					ConnectionType: collectionKey.ConnectionType,
				}] = header
			}
			for _, verification := range apiCollection.Verifications {
				if verification.ParseDirective.FunctionTag != spectypes.FUNCTION_TAG_VERIFICATION {
					// A verification that names a tag instead of carrying its own
					// template borrows a directive. Take the one from ITS OWN
					// collection first (MAG-3296): taggedApis holds a single
					// directive per tag — the first collection to declare it — so
					// borrowing from there gave every collection the base one.
					// Acala's `evm` pruning verification names GET_EARLIEST_BLOCK
					// and was rewritten to probe with the base collection's
					// Substrate chain_getBlockHash, which the EVM node it was
					// meant to check cannot answer.
					//
					// taggedApis stays the fallback, so a collection that borrows a
					// tag it does not itself declare still resolves exactly as before.
					borrowed := findParseDirectiveByTag(apiCollection, verification.ParseDirective.FunctionTag)
					if borrowed == nil {
						if container, ok := taggedApis[verification.ParseDirective.FunctionTag]; ok {
							borrowed = container.Parsing
						}
					}
					if borrowed != nil {
						verification.ParseDirective = borrowed
					} else {
						utils.FormatError("Bad verification definition", fmt.Errorf("verification function tag is not defined in the collections parse directives"), utils.LogAttr("function_tag", verification.ParseDirective.FunctionTag))
						continue
					}
				}

				for _, parseValue := range verification.Values {
					verificationKey := VerificationKey{
						Extension: parseValue.Extension,
						Addon:     apiCollection.CollectionData.AddOn,
					}
					if parseValue.Severity == spectypes.ParseValue_PartialFail && verificationKey == (VerificationKey{}) {
						utils.FormatWarning("a basic check has no smaller part to switch off: its PartialFail acts as Fail", nil,
							utils.LogAttr("verification", verification.Name))
					}

					verCont := VerificationContainer{
						InternalPath:    apiCollection.CollectionData.InternalPath,
						ConnectionType:  apiCollection.CollectionData.Type,
						Name:            verification.Name,
						ParseDirective:  *verification.ParseDirective,
						Value:           parseValue.ExpectedValue,
						LatestDistance:  parseValue.LatestDistance,
						VerificationKey: verificationKey,
						Severity:        parseValue.Severity,
					}

					internalPath := apiCollection.CollectionData.InternalPath
					if extensionVerifications, ok := verifications[verificationKey]; !ok {
						verifications[verificationKey] = map[string][]VerificationContainer{internalPath: {verCont}}
					} else if collectionVerifications, ok := extensionVerifications[internalPath]; !ok {
						verifications[verificationKey][internalPath] = []VerificationContainer{verCont}
					} else {
						verifications[verificationKey][internalPath] = append(collectionVerifications, verCont)
					}
				}
			}
			apiCollections[collectionKey] = apiCollection
		}
		// A method that only a disabled collection declares is refused like a disabled api,
		// instead of missing the lookup and being relayed as a Default- api (MAG-5931).
		for _, apiCollection := range disabledCollections {
			addDisabledCollectionApis(serverApis, apiCollection, rpcInterface)
		}
		if rpcInterface == spectypes.APIInterfaceRest {
			dropDisabledSingleSegmentTwins(serverApis)
		}
	}
	markPathsServingRoot(retInternalPaths, baseApis, subscriptionApis)
	for _, name := range spectypes.TakeUnknownSeverities() {
		utils.FormatWarning("a spec names a verification severity this router does not know: it reads as the default for where its check sits", nil,
			utils.LogAttr("severity", name))
	}
	return retInternalPaths, serverApis, taggedApis, apiCollections, headers, verifications
}

// baseApiKey is one api a base collection answers, by name and connection type.
type baseApiKey struct {
	name           string
	connectionType string
}

// collectBaseApis records the enabled apis of a base (add-on-less) collection
// under its internal path, and the names its subscription directives use.
func collectBaseApis(baseApis map[string]map[baseApiKey]struct{}, subscriptionApis map[string]struct{}, apiCollection *spectypes.ApiCollection) {
	path := apiCollection.CollectionData.InternalPath
	if baseApis[path] == nil {
		baseApis[path] = map[baseApiKey]struct{}{}
	}
	for _, api := range apiCollection.Apis {
		if api.Enabled {
			baseApis[path][baseApiKey{name: api.Name, connectionType: apiCollection.CollectionData.Type}] = struct{}{}
		}
	}
	for _, parsing := range apiCollection.ParseDirectives {
		switch parsing.FunctionTag {
		case spectypes.FUNCTION_TAG_SUBSCRIBE, spectypes.FUNCTION_TAG_UNSUBSCRIBE, spectypes.FUNCTION_TAG_UNSUBSCRIBE_ALL:
			subscriptionApis[parsing.ApiName] = struct{}{}
		}
	}
}

// markPathsServingRoot sets ServesRoot on every non-root base path that answers
// all of the root base collection's apis. Subscription apis are left out: they
// travel over ws, and the question is whether an http url can take root
// traffic. A root with no such apis is served by nothing.
func markPathsServingRoot(internalPaths map[string]InternalPath, baseApis map[string]map[baseApiKey]struct{}, subscriptionApis map[string]struct{}) {
	rootApis := make([]baseApiKey, 0, len(baseApis[""]))
	for api := range baseApis[""] {
		if _, subscription := subscriptionApis[api.name]; !subscription {
			rootApis = append(rootApis, api)
		}
	}
	if len(rootApis) == 0 {
		return
	}
	for path, entry := range internalPaths {
		if path == "" || entry.Addon != "" {
			continue
		}
		servesAll := true
		for _, api := range rootApis {
			if _, ok := baseApis[path][api]; !ok {
				servesAll = false
				break
			}
		}
		entry.ServesRoot = servesAll
		internalPaths[path] = entry
	}
}

func (bcp *BaseChainParser) ExtensionsParser() *extensionslib.ExtensionParser {
	return &bcp.extensionParser
}

// restPlaceholderRegex finds the {placeholder} segments of a REST spec api name.
var restPlaceholderRegex = regexp.MustCompile(`{[^}]+}`)

// The patterns a placeholder compiles into (restApiNameToRegex): an inner one, with a slash after it,
// must not be empty; a trailing one may.
//
// {name} is one path segment. {name=**} is one or more, slashes included, as grpc-gateway reads it: an
// IBC denom is itself a path (transfer/channel-0/uatom), so a node serves
// /ibc/apps/transfer/v1/denom_traces/transfer/channel-0/uatom on /denom_traces/{hash=**} (MAG-6218).
//
// A multi-segment pattern never ends on a slash. A path with a trailing slash reaches it as it reaches
// a single-segment one, through the slash-insensitive match, so it cannot claim an exact match that
// would outrank a more specific sibling.
const (
	restSegmentPattern      = `[^\/\s]+`
	restTailPattern         = `[^\/\s]*`
	restMultiSegmentPattern = `[^\/\s](?:\S*[^\/\s])?`
	restMultiTailPattern    = `(?:` + restMultiSegmentPattern + `)?`

	// restMultiSegmentSuffix ends a placeholder that spans path segments.
	restMultiSegmentSuffix = "=**}"
)

// restApiNameToRegex turns a REST spec api name into the pattern stored on its ApiKey: each
// {placeholder} becomes a single path segment, each {placeholder=**} one or more, and everything else
// is literal. A trailing placeholder may match empty, an inner one may not.
func restApiNameToRegex(apiName string) string {
	var pattern strings.Builder
	literalStart := 0
	for _, placeholder := range restPlaceholderRegex.FindAllStringIndex(apiName, -1) {
		start, end := placeholder[0], placeholder[1]
		pattern.WriteString(regexp.QuoteMeta(apiName[literalStart:start]))
		literalStart = end
		inner := strings.HasPrefix(apiName[end:], "/")
		multiSegment := strings.HasSuffix(apiName[start:end], restMultiSegmentSuffix)
		switch {
		case multiSegment && inner:
			pattern.WriteString(restMultiSegmentPattern)
		case multiSegment:
			pattern.WriteString(restMultiTailPattern)
		case inner:
			pattern.WriteString(restSegmentPattern)
		default:
			pattern.WriteString(restTailPattern)
		}
	}
	pattern.WriteString(regexp.QuoteMeta(apiName[literalStart:]))
	return pattern.String()
}

// trimOptionalTrailingSlash drops one trailing slash, leaving a bare "/" untouched —
// several specs (ARWEAVE, APT1, XLM) name a real api exactly "/".
func trimOptionalTrailingSlash(path string) string {
	if len(path) > 1 && strings.HasSuffix(path, "/") {
		return path[:len(path)-1]
	}
	return path
}

// newRestApiContainer keys a REST api by the pattern its name compiles to — the name is a
// path template, so it is matched per request rather than looked up — and precompiles that
// pattern so a lookup never calls regexp.Compile.
func newRestApiContainer(api *spectypes.Api, collectionKey CollectionKey) (ApiKey, ApiContainer, error) {
	apiPattern := restApiNameToRegex(api.Name)
	matcher, err := buildRestApiMatcher(api.Name, apiPattern)
	if err != nil {
		return ApiKey{}, ApiContainer{}, err
	}
	key := ApiKey{
		Name:           apiPattern,
		ConnectionType: collectionKey.ConnectionType,
	}
	container := ApiContainer{
		api:           api,
		collectionKey: collectionKey,
		restMatcher:   matcher,
	}
	return key, container, nil
}

// restApiMatcher holds everything matchSpecApiByName needs for one REST api. It is built
// once per api at spec load, so a lookup costs matches rather than compiles, and it carries
// the rank that decides between apis whose patterns both cover the requested path.
type restApiMatcher struct {
	name         string
	pattern      *regexp.Regexp // ^name$
	trimmed      *regexp.Regexp // ^name without its trailing slash$, or pattern when it has none
	multiSegment int            // {…=**} placeholders in the spec name — fewer is more specific
	placeholders int            // {…} placeholders in the spec name, {…=**} included — fewer is more specific
	literalLen   int            // characters outside those placeholders — longer is more specific
}

// buildRestApiMatcher compiles the patterns for one REST spec api name.
func buildRestApiMatcher(apiName, apiPattern string) (*restApiMatcher, error) {
	pattern, err := regexp.Compile("^" + apiPattern + "$")
	if err != nil {
		return nil, err
	}
	trimmed := pattern
	if trimmedPattern := trimOptionalTrailingSlash(apiPattern); trimmedPattern != apiPattern {
		trimmed, err = regexp.Compile("^" + trimmedPattern + "$")
		if err != nil {
			return nil, err
		}
	}
	// Ranked off the compiled pattern rather than the spec name: a serverApis map built by
	// hand carries only the pattern, and ranking both the same way keeps the two paths from
	// disagreeing. The trailing multi-segment pattern goes first, since it holds the inner one;
	// neither holds a single-segment pattern.
	multiSegment := strings.Count(apiPattern, restMultiSegmentPattern)
	placeholders := multiSegment + strings.Count(apiPattern, restSegmentPattern) + strings.Count(apiPattern, restTailPattern)
	literal := apiPattern
	for _, placeholder := range []string{restMultiTailPattern, restMultiSegmentPattern, restSegmentPattern, restTailPattern} {
		literal = strings.ReplaceAll(literal, placeholder, "")
	}
	return &restApiMatcher{
		name:         apiName,
		pattern:      pattern,
		trimmed:      trimmed,
		multiSegment: multiSegment,
		placeholders: placeholders,
		literalLen:   len(literal),
	}, nil
}

// moreSpecificThan orders two apis that both cover the requested path.
//
// A match on the path exactly as sent beats a slash-insensitive one, so relaxing the slash
// can never re-route a request that resolves today. Beyond that the most specific name
// wins: a literal segment describes a path better than a {placeholder} that happens to
// swallow it, which is what keeps ARWEAVE /info on the 10-CU /info instead of the 20-CU
// /{id}. For the same reason a {placeholder=**} comes after any name that fits the path
// without one: it covers every path under its prefix, so TSC's
// /cosmos/bank/v1beta1/denoms_metadata/{denom} keeps a one-segment denom from its sibling
// /cosmos/bank/v1beta1/denoms_metadata/{denom=**}.
//
// Two distinct names can still rank equal: /a/{x}/c and /a/b/{y} both cover /a/b/c with one
// placeholder and five literal characters, and they compile to different patterns, so they
// do not collapse into one ApiKey the way {address_bytes} and {address_string} do. No shape
// in the catalog reaches that today, but it is reachable, so the last resort is the api name
// — without a total order the winner is Go map iteration order: a coin flip per call between
// apis that can carry different compute units and different block parsing.
//
// Comparing names lexicographically is also the right answer rather than merely a stable one:
// '{' sorts above every character a path segment holds, so it reads as "literal beats
// placeholder at the first segment where the two names differ" — the precedence an HTTP
// router applies.
func (m *restApiMatcher) moreSpecificThan(exact bool, other *restApiMatcher, otherExact bool) bool {
	if exact != otherExact {
		return exact
	}
	if m.multiSegment != other.multiSegment {
		return m.multiSegment < other.multiSegment
	}
	if m.placeholders != other.placeholders {
		return m.placeholders < other.placeholders
	}
	if m.literalLen != other.literalLen {
		return m.literalLen > other.literalLen
	}
	return m.name < other.name
}

// matchSpecApiByName returns the service api that best matches the given name.
//
// A trailing slash is optional on both sides: specs name apis both ways (TEZOS omits it,
// STACKS carries it) and clients send either form, while the compiled name is anchored
// "^...$" so the slash alone used to decide the match. A path that misses here falls
// through to defaultApiContainer, which bills a flat 20 compute units and pins block
// parsing to latest, so a miss is a routing error and not only a metrics one.
//
// More than one api can cover the same path — a literal name and the {placeholder} sibling
// that swallows it, or two placeholders over one path — so every candidate is ranked and
// the most specific one wins (see moreSpecificThan). The scan only stops early on a literal
// name matching the path as sent, which nothing else can outrank.
func matchSpecApiByName(name, connectionType string, serverApis map[ApiKey]ApiContainer) (*ApiContainer, bool) {
	matched, ok, foundNameOnDifferentConnectionType := findSpecApiByName(name, connectionType, serverApis)
	if !ok && foundNameOnDifferentConnectionType != "" { // its hard to notice when we have an API on only one connection type.
		utils.FormatWarning("API was found on a different connection type", nil,
			utils.Attribute{Key: "connection_type_found", Value: foundNameOnDifferentConnectionType},
			utils.Attribute{Key: "connection_type_requested", Value: connectionType},
			utils.LogAttr("requested_api", name),
		)
	}
	return matched, ok
}

// findSpecApiByName is matchSpecApiByName without its log line: the match, and when there is none,
// a connection type the name is served with instead ("" for none).
func findSpecApiByName(name, connectionType string, serverApis map[ApiKey]ApiContainer) (*ApiContainer, bool, string) {
	foundNameOnDifferentConnectionType := ""
	trimmedName := trimOptionalTrailingSlash(name)
	// Whether the request carried a trailing slash at all. When it did not, trimmedName is
	// name, so for an api whose own name carries none either the slash-insensitive match in
	// the loop is the exact match re-run against the same string — see below.
	requestHadTrailingSlash := trimmedName != name

	var best *ApiContainer
	var bestMatcher *restApiMatcher
	bestExact := false

	for apiKey, apiCont := range serverApis {
		matcher := apiCont.restMatcher
		if matcher == nil {
			// Every REST api is keyed through newRestApiContainer, which always compiles a
			// matcher, so this is unreachable. Matching without one would mean compiling in
			// the loop — the per-lookup cost the precompilation exists to remove — so an
			// entry that arrived some other way is dropped loudly rather than absorbed.
			utils.FormatError("REST api container has no compiled matcher", nil, utils.Attribute{Key: "apiKey", Value: apiKey})
			continue
		}
		exact := matcher.pattern.MatchString(name)
		if !exact {
			// With a slash on neither side, trimmed is pattern and trimmedName is name, so
			// the match below is the one above against the same string and can only fail
			// again. That is the common case — most requests arrive without a trailing
			// slash, and only STACKS names apis with one — so it is skipped rather than
			// paid for on every candidate of every lookup.
			if !requestHadTrailingSlash && matcher.trimmed == matcher.pattern {
				continue
			}
			if !matcher.trimmed.MatchString(trimmedName) {
				continue
			}
		}
		if apiKey.ConnectionType != connectionType {
			// its hard to notice when we have an API on only one connection type.
			foundNameOnDifferentConnectionType = apiKey.ConnectionType
			continue
		}
		if exact && matcher.placeholders == 0 {
			// A literal name matching the path as sent cannot be beaten: two distinct
			// literal names cannot match one string, and every other candidate ranks lower.
			matched := apiCont
			return &matched, true, ""
		}
		if best == nil || matcher.moreSpecificThan(exact, bestMatcher, bestExact) {
			matched := apiCont
			best, bestMatcher, bestExact = &matched, matcher, exact
		}
	}

	if best != nil {
		return best, true, ""
	}
	return nil, false, foundNameOnDifferentConnectionType
}
