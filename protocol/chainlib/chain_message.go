package chainlib

import (
	"math"
	"strings"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/parser"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

type updatableRPCInput interface {
	rpcInterfaceMessages.GenericMessage
	UpdateLatestBlockInMessage(latestBlock uint64, modifyContent bool) (success bool)
	AppendHeader(metadata []pairingtypes.Metadata)
	GetRawRequestHash() ([]byte, error)
}

type baseChainMessageContainer struct {
	api                    *spectypes.Api
	latestRequestedBlock   int64
	requestedBlockHashes   []string
	earliestRequestedBlock int64
	msg                    updatableRPCInput
	apiCollection          *spectypes.ApiCollection
	extensions             []*spectypes.Extension
	// unavailableExtensions are extensions the caller asked for (router-extension) that the spec
	// knows but no node on this router offers. The request is served without them; they are kept
	// so the reply can say so (MAG-3935).
	unavailableExtensions []string
	timeoutOverride       time.Duration
	forceCacheRefresh     bool
	parseDirective        *spectypes.ParseDirective // setting the parse directive related to the api, can be nil
	usedDefaultValue      bool
	// blocklessElement is set when an element of the request names no block and so took no part
	// in its requested block (requestedBlockFold, MAG-4650).
	blocklessElement bool
	// batchElements are a batch's requests as the parser read them, in the batch's order: which are
	// writes, the add-on each needs, and each one's id (BatchElements). nil for a single request.
	batchElements []BatchElement

	// resultErrorParsingMethod passed by each api interface message to parse the result of the message
	// and validate it doesn't contain a node error
	resultErrorParsingMethod func(data []byte, httpStatusCode int) (hasError bool, errorMessage string)
	// batchResponseMethod is set on a batch only. From one walk of the reply it gives what
	// resultErrorParsingMethod says and whether the reply holds an element its chain's rule reads as
	// failed, even when a sibling's success masks it (CheckBatchResponse).
	batchResponseMethod func(data []byte, httpStatusCode int) (hasError bool, errorMessage string, hasFailedElement bool)
}

func (bcmc *baseChainMessageContainer) UpdateEarliestInMessage(incomingEarliest int64) bool {
	updatedSuccessfully := false
	if bcmc.earliestRequestedBlock != spectypes.EARLIEST_BLOCK {
		// check earliest is not unset (0) or incoming is lower than current value
		if bcmc.earliestRequestedBlock == 0 || bcmc.earliestRequestedBlock > incomingEarliest {
			bcmc.earliestRequestedBlock = incomingEarliest
			updatedSuccessfully = true
		}
	}
	return updatedSuccessfully
}

// foldParsedEarliest folds the range lower bound the parsers read for one message (a
// PARSER_TYPE_BLOCK_EARLIEST parser, e.g. trace_filter's fromBlock) into currentEarliest, the
// earliest block known so far for the request. The container reads an earliest block of 0 as
// "none", and a range that starts at block 0 starts at the chain's first block, so 0 is folded in
// as EARLIEST_BLOCK. A message whose parsers read no bound leaves currentEarliest as it is.
func foldParsedEarliest(currentEarliest int64, parsedInput *parser.ParsedInput) int64 {
	earliest, ok := parsedInput.GetEarliestBlock()
	if !ok {
		return currentEarliest
	}
	if earliest == 0 {
		earliest = spectypes.EARLIEST_BLOCK
	}
	return CombineEarliestRequestedBlock(currentEarliest, earliest)
}

// applyParsedRange gives a single request the range lower bound its parsers read, so the archive
// rule judges the range on its deepest block. Without such a bound the message is left as built:
// no earliest of its own, read as the main block.
func (bcmc *baseChainMessageContainer) applyParsedRange(parsedInput *parser.ParsedInput) {
	if earliest := foldParsedEarliest(bcmc.latestRequestedBlock, parsedInput); earliest != bcmc.latestRequestedBlock {
		bcmc.earliestRequestedBlock = earliest
	}
}

func (bcnc *baseChainMessageContainer) GetRequestedBlocksHashes() []string {
	return bcnc.requestedBlockHashes
}

// returning parse directive for the api. can be nil.
func (bcnc *baseChainMessageContainer) GetParseDirective() *spectypes.ParseDirective {
	return bcnc.parseDirective
}

func (pm *baseChainMessageContainer) GetRawRequestHash() ([]byte, error) {
	// Compute fresh each call rather than memoizing into a struct field: the relay processor runs
	// CONCURRENT provider attempts on the same protocol message, so a lazy cache write here raced the
	// other attempts' reads (data race under -race). A struct-level lock/Once is not an option — this
	// type has value-receiver methods, so any sync field would trip `go vet copylocks`. The underlying
	// msg.GetRawRequestHash() is a pure function of the message's immutable fields (method/params/
	// headers → sha256), so recomputing it is cheap and inherently race-free.
	return pm.msg.GetRawRequestHash()
}

// CheckBatchResponse reads a batch reply once and gives both answers the router needs of it: what
// CheckResponseError says (hasError, errorMessage), and whether the reply holds an element its chain's
// rule reads as failed, beside a success or not (hasFailedElement). isBatch is false, and nothing is
// read, when msg is not a batch (a ProtocolMessage around one is unwrapped): the caller then asks
// CheckResponseError itself. One walk serves both, so this check reads a batch reply once (MAG-5810);
// the sender reads the elements of a batch with a failed element once more, each by its own verdict.
//
// Whether a batch with a failed element beside an answer is a node error is
// --batch-node-error-on-any's call (rpcInterfaceMessages.BatchNodeErrorOnAny): with it on, the
// default since ticket 5248, it is; with it off, the answer masks the failed element and it is not.
// Either way the batch is never cached (MAG-5061 item 3; Part I R-O: "cached only if every element
// is a non-null C1"), and a JSON-RPC batch is not sent again unless every element is a rate limit
// (Part I R-O). Whether it carries the node-error header is the sender's reading of each element
// (Part I's header row: "on a composite, when any element is not C1"): a Tendermint abci_query's
// application error, which this rule reads as failed, is the application's answer there, as one
// abci_query is. What a failed element does to its provider is not decided here: R-0.3 keeps a C2
// element from ever counting against it, and R-O's side effects of the other classes, once per
// class per reply (a C4 element pauses the provider, C5 elements count toward N, a C6 element
// triggers a probe), are the sender's batch reading (common.BatchReading, ticket 5248; Part IV
// Appendix C row 29).
func CheckBatchResponse(msg ChainMessage, data []byte, httpStatusCode int) (hasError bool, errorMessage string, hasFailedElement bool, isBatch bool) {
	for {
		switch m := msg.(type) {
		case *BaseProtocolMessage:
			msg = m.ChainMessage
		case *baseChainMessageContainer:
			if m.batchResponseMethod == nil {
				return false, "", false, false
			}
			hasError, errorMessage, hasFailedElement = m.batchResponseMethod(data, httpStatusCode)
			return hasError, errorMessage, hasFailedElement, true
		default:
			return false, "", false, false
		}
	}
}

// not necessary for base chain message.
func (bcnc *baseChainMessageContainer) CheckResponseError(data []byte, httpStatusCode int) (hasError bool, errorMessage string) {
	if bcnc.resultErrorParsingMethod == nil {
		utils.FormatError("tried calling resultErrorParsingMethod when it is not set", nil)
		return false, ""
	}
	return bcnc.resultErrorParsingMethod(data, httpStatusCode)
}

func (bcnc *baseChainMessageContainer) TimeoutOverride(override ...time.Duration) time.Duration {
	if len(override) > 0 {
		bcnc.timeoutOverride = override[0]
	}
	return bcnc.timeoutOverride
}

func (bcnc *baseChainMessageContainer) SetForceCacheRefresh(force bool) bool {
	bcnc.forceCacheRefresh = force
	return bcnc.forceCacheRefresh
}

func (bcnc *baseChainMessageContainer) GetForceCacheRefresh() bool {
	return bcnc.forceCacheRefresh
}

func (bcnc baseChainMessageContainer) AppendHeader(metadata []pairingtypes.Metadata) {
	bcnc.msg.AppendHeader(metadata)
}

func (bcnc baseChainMessageContainer) GetApi() *spectypes.Api {
	return bcnc.api
}

func (bcnc baseChainMessageContainer) GetApiCollection() *spectypes.ApiCollection {
	return bcnc.apiCollection
}

func (bcnc baseChainMessageContainer) RequestedBlock() (latest int64, earliest int64) {
	if bcnc.earliestRequestedBlock == 0 {
		// earliest is optional and not set here
		return bcnc.latestRequestedBlock, bcnc.latestRequestedBlock
	}
	return bcnc.latestRequestedBlock, bcnc.earliestRequestedBlock
}

func (bcnc baseChainMessageContainer) GetRPCMessage() rpcInterfaceMessages.GenericMessage {
	return bcnc.msg
}

// HasBlocklessElement reports whether an element of the request names no block and so took no
// part in its requested block (MAG-4650).
func (bcnc baseChainMessageContainer) HasBlocklessElement() bool {
	return bcnc.blocklessElement
}

// IsBatch returns true if this is a batch request (e.g., JSON-RPC batch)
func (bcnc baseChainMessageContainer) IsBatch() bool {
	_, isBatch := bcnc.msg.(*rpcInterfaceMessages.JsonrpcBatchMessage)
	return isBatch
}

func (bcnc *baseChainMessageContainer) UpdateLatestBlockInMessage(latestBlock int64, modifyContent bool) (modifiedOnLatestReq bool) {
	requestedBlock, _ := bcnc.RequestedBlock()
	if latestBlock <= spectypes.NOT_APPLICABLE || requestedBlock != spectypes.LATEST_BLOCK {
		return false
	}
	success := bcnc.msg.UpdateLatestBlockInMessage(uint64(latestBlock), modifyContent)
	if success {
		bcnc.latestRequestedBlock = latestBlock
		return true
	}
	return false
}

func (bcnc *baseChainMessageContainer) GetExtensions() []*spectypes.Extension {
	utils.FormatTrace("[Archive Debug] GetExtensions called", utils.LogAttr("extensions", len(bcnc.extensions)))
	return bcnc.extensions
}

// OverrideExtensions adds the extensions the request's router-extension directive names. One that
// no node on this router offers is recorded, so the reply can tell the caller it was dropped.
func (bcnc *baseChainMessageContainer) OverrideExtensions(extensionNames []string, extensionParser *extensionslib.ExtensionParser) {
	bcnc.addExtensions(extensionNames, extensionParser, true)
}

// addRouterExtensions adds extensions the router requires on its own, such as archive for an
// eth_call deep behind the head. The caller did not ask for them, so one that no node offers is
// not recorded: the reply names only what the caller requested (MAG-3935).
func (bcnc *baseChainMessageContainer) addRouterExtensions(extensionNames []string, extensionParser *extensionslib.ExtensionParser) {
	bcnc.addExtensions(extensionNames, extensionParser, false)
}

// adds the following extensions. callerRequested says whether the caller asked for them; only
// then is one that no node offers recorded as unavailable.
func (bcnc *baseChainMessageContainer) addExtensions(extensionNames []string, extensionParser *extensionslib.ExtensionParser, callerRequested bool) {
	utils.FormatTrace("[Archive Debug] OverrideExtensions called", utils.LogAttr("extensionNames", extensionNames), utils.LogAttr("existingExtensions", len(bcnc.extensions)))
	existingExtensions := map[string]struct{}{}
	for _, extension := range bcnc.extensions {
		existingExtensions[extension.Name] = struct{}{}
	}
	// Already reported as unavailable by an earlier call (override, then additional): looking it
	// up again would only record it twice.
	for _, extensionName := range bcnc.unavailableExtensions {
		existingExtensions[extensionName] = struct{}{}
	}
	for _, extensionName := range extensionNames {
		if _, ok := existingExtensions[extensionName]; !ok {
			existingExtensions[extensionName] = struct{}{}
			extensionKey := extensionslib.ExtensionKey{
				Extension:      extensionName,
				ConnectionType: bcnc.apiCollection.CollectionData.ApiInterface,
				InternalPath:   bcnc.apiCollection.CollectionData.InternalPath,
				Addon:          bcnc.apiCollection.CollectionData.AddOn,
			}
			utils.FormatTrace("[Archive Debug] Looking for extension", utils.LogAttr("extensionKey", extensionKey), utils.LogAttr("configuredExtensions", extensionParser.GetConfiguredExtensions()))
			extension := extensionParser.GetExtension(extensionKey)
			if extension != nil {
				bcnc.extensions = append(bcnc.extensions, extension)
				bcnc.updateCUForApi(extension)
				utils.FormatTrace("[Archive Debug] Extension added", utils.LogAttr("extensionName", extensionName), utils.LogAttr("totalExtensions", len(bcnc.extensions)))
			} else {
				if callerRequested {
					// Readers of this list keep the name past the request (the warn-once register's
					// keys, metric labels, which Prometheus does not copy). Today's listeners already
					// hand over owned header strings (detachedReqHeaders, MAG-3881), so this clone is a
					// guard, not the fix: a listener that passed fasthttp's per-connection buffer
					// through would have the next keep-alive request rewrite the name in place.
					bcnc.unavailableExtensions = append(bcnc.unavailableExtensions, strings.Clone(extensionName))
				}
				utils.FormatTrace("[Archive Debug] Extension not found", utils.LogAttr("extensionName", extensionName), utils.LogAttr("extensionKey", extensionKey))
			}
		} else {
			utils.FormatTrace("[Archive Debug] Extension already exists", utils.LogAttr("extensionName", extensionName))
		}
	}
	utils.FormatTrace("[Archive Debug] OverrideExtensions completed", utils.LogAttr("finalExtensions", len(bcnc.extensions)))
}

// GetUnavailableExtensions returns the extensions the caller requested that no node on this
// router offers, in request order. The request was served without them.
func (bcnc *baseChainMessageContainer) GetUnavailableExtensions() []string {
	return bcnc.unavailableExtensions
}

func (bcnc *baseChainMessageContainer) GetUsedDefaultValue() bool {
	return bcnc.usedDefaultValue
}

func (bcnc *baseChainMessageContainer) SetExtension(extension *spectypes.Extension) {
	if len(bcnc.extensions) > 0 {
		for _, ext := range bcnc.extensions {
			if ext.Name == extension.Name {
				// already existing, no need to add
				return
			}
		}
		bcnc.extensions = append(bcnc.extensions, extension)
	} else {
		bcnc.extensions = []*spectypes.Extension{extension}
	}
	bcnc.updateCUForApi(extension)
}

func (bcnc *baseChainMessageContainer) updateCUForApi(extension *spectypes.Extension) {
	copyApi := *bcnc.api // we can't modify this because it points to an object inside the chainParser
	copyApi.ComputeUnits = uint64(math.Floor(float64(extension.GetCuMultiplier()) * float64(copyApi.ComputeUnits)))
	bcnc.api = &copyApi
}

// newSingleChainMessage builds the container for one (non-batch) request: its api and collection,
// the block and hashes it asked about, the parse directive its api carries, and the interface's
// check for an error inside a reply.
func newSingleChainMessage(api *spectypes.Api, apiCollection *spectypes.ApiCollection, requestedBlock int64, requestedBlockHashes []string, msg updatableRPCInput, resultErrorParsingMethod func(data []byte, httpStatusCode int) (hasError bool, errorMessage string), usedDefaultValue bool) *baseChainMessageContainer {
	return &baseChainMessageContainer{
		api:                      api,
		apiCollection:            apiCollection,
		latestRequestedBlock:     requestedBlock,
		requestedBlockHashes:     requestedBlockHashes,
		msg:                      msg,
		resultErrorParsingMethod: resultErrorParsingMethod,
		parseDirective:           GetParseDirective(api, apiCollection),
		usedDefaultValue:         usedDefaultValue,
	}
}

// newParsedChainMessage is newSingleChainMessage for the interfaces whose parser reads the block
// and hashes into a ParsedInput (gRPC, REST, GraphQL). requestedBlockHashes, when not nil,
// replaces the parsed hashes.
func newParsedChainMessage(api *spectypes.Api, apiCollection *spectypes.ApiCollection, parsedInput *parser.ParsedInput, requestedBlockHashes []string, msg updatableRPCInput, resultErrorParsingMethod func(data []byte, httpStatusCode int) (hasError bool, errorMessage string)) *baseChainMessageContainer {
	if requestedBlockHashes == nil {
		requestedBlockHashes, _ = parsedInput.GetBlockHashes()
	}
	return newSingleChainMessage(api, apiCollection, parsedInput.GetBlock(), requestedBlockHashes, msg, resultErrorParsingMethod, parsedInput.UsedDefaultValue)
}

type CraftData struct {
	Path           string
	Data           []byte
	ConnectionType string
	InternalPath   string
}

// parseCraftedMessage parses a request its caller crafted in full (a chain fetcher's filled-in
// template) and stamps the caller's headers on it.
func parseCraftedMessage(chainParser ChainParser, url string, data []byte, connectionType string, metadata []pairingtypes.Metadata) (ChainMessageForSend, error) {
	chainMessage, err := chainParser.ParseMsg(url, data, connectionType, metadata, extensionslib.ExtensionInfo{LatestBlock: 0})
	if err == nil {
		chainMessage.AppendHeader(metadata)
	}
	return chainMessage, err
}

// parseCraftedJsonrpcMessage is parseCraftedMessage for JSON-RPC and Tendermint, which send the
// request to the internal path it names when it has one. gRPC and REST do not: gRPC has no
// internal paths and REST carries the path in the api name.
func parseCraftedJsonrpcMessage(chainParser ChainParser, craftData *CraftData, metadata []pairingtypes.Metadata) (ChainMessageForSend, error) {
	path := craftData.Path
	if craftData.InternalPath != "" {
		path = craftData.InternalPath
	}
	return parseCraftedMessage(chainParser, path, craftData.Data, craftData.ConnectionType, metadata)
}

// newCraftedJsonrpcMessage is the parameterless JSON-RPC request JSON-RPC and Tendermint craft
// for a parse directive that has no template.
func newCraftedJsonrpcMessage(apiName string, metadata []pairingtypes.Metadata) rpcInterfaceMessages.JsonrpcMessage {
	return rpcInterfaceMessages.JsonrpcMessage{
		Version:     "2.0",
		ID:          []byte("1"),
		Method:      apiName,
		Params:      nil,
		BaseMessage: chainproxy.BaseMessage{Headers: metadata},
	}
}

func CraftChainMessage(parsing *spectypes.ParseDirective, connectionType string, chainParser ChainParser, craftData *CraftData, metadata []pairingtypes.Metadata) (ChainMessageForSend, error) {
	return chainParser.CraftMessage(parsing, connectionType, craftData, metadata)
}
