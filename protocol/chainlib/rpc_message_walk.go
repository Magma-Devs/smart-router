package chainlib

import (
	"fmt"
	"strings"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/parser"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

type rpcMessageWalk struct {
	blockless        bool
	api              *spectypes.Api
	collection       *spectypes.ApiCollection
	latest, earliest int64
	hashes           []string
	usedDefault      bool
	// elements are a batch's requests as the walk read them, in the batch's order; nil for a single
	// request (BatchElements).
	elements []BatchElement
}

// walkRPCMessages folds method costs, categories, headers and requested blocks for both
// RPC interfaces. jsonRPC enables only Ethereum's archive-depth and genesis handling;
// Tendermint's zero height keeps its own meaning. Each caller retains its wire format.
func (apip *BaseChainParser) walkRPCMessages(msgs []rpcInterfaceMessages.JsonrpcMessage, connectionType, internalPath string, metadata []pairingtypes.Metadata, isBatch, jsonRPC bool, extensionInfo *extensionslib.ExtensionInfo) (*rpcMessageWalk, error) {
	var api *spectypes.Api
	var apiCollection *spectypes.ApiCollection
	var blockFold requestedBlockFold
	blockHashes := []string{}
	parsedDefault := true
	var elements []BatchElement
	// A batch's api name is its elements' names joined by SEP, written once per element: joined onto
	// the growing name instead, the copying grows with the square of the batch's size.
	var batchName strings.Builder
	if isBatch {
		elements = make([]BatchElement, 0, len(msgs))
	}
	for idx, msg := range msgs {
		parsedInput := parser.NewParsedInput()
		apiCont, err := apip.getSupportedApi(ApiKey{Name: msg.Method, ConnectionType: connectionType, InternalPath: internalPath})
		if err != nil {
			// A method the spec switches off: a write in the request is refused unsent.
			return nil, apip.withRequestWrites(err, msgs, connectionType, internalPath)
		}

		apiCollectionForMessage, err := apip.getApiCollection(connectionType, apiCont.collectionKey.InternalPath, apiCont.collectionKey.Addon)
		if err != nil {
			return nil, fmt.Errorf("could not find the interface %s in the service %s, %w", connectionType, apiCont.api.Name, err)
		}

		if isBatch {
			elements = append(elements, BatchElement{
				Write:        apiCont.api.GetCategory().Stateful == common.CONSISTENCY_SELECT_ALL_PROVIDERS,
				Subscription: isSubscriptionDirective(GetParseDirective(apiCont.api, apiCollectionForMessage)),
				AddOn:        apiCollectionForMessage.CollectionData.AddOn,
				ID:           msg.ID,
			})
		}

		metadata, overwriteReqBlock, _ := apip.HandleHeaders(metadata, apiCollectionForMessage, spectypes.Header_pass_send)
		settingHeaderDirective, _, _ := apip.GetParsingByTag(spectypes.FUNCTION_TAG_SET_LATEST_IN_METADATA)
		// msg is a copy of msgs[idx], and the message sent to the node is built from msgs, so the
		// headers go onto the element itself; written to the copy alone, they never reached the
		// node (MAG-3079). The copy keeps them too, for the reads below.
		msgs[idx].BaseMessage = jsonrpcBaseMessage(metadata, settingHeaderDirective)
		msg.BaseMessage = msgs[idx].BaseMessage

		if overwriteReqBlock == "" {
			// Fetch requested block, it is used for data reliability
			parsedInput = parser.ParseBlockFromParams(msg, apiCont.api.BlockParsing, apiCont.api.Parsers)
			if hashes, err := parsedInput.GetBlockHashes(); err == nil {
				blockHashes = append(blockHashes, hashes...)
			}
			if !parsedInput.UsedDefaultValue {
				parsedDefault = false
			}
		} else {
			parsedBlock, err := msg.ParseBlock(overwriteReqBlock)
			parsedInput.SetBlock(parsedBlock)
			if err != nil {
				utils.FormatError("failed parsing block from an overwrite header", err,
					utils.LogAttr("chain", apip.spec.Name),
					utils.LogAttr("overwriteReqBlock", overwriteReqBlock),
				)
				parsedInput.SetBlock(spectypes.NOT_APPLICABLE)
			} else {
				parsedInput.UsedDefaultValue = false
			}
		}

		parsedBlock := parsedInput.GetBlock()

		// Route eth_call requests for blocks deeper than ethCallArchiveBlockDepth behind the head to
		// archive. Guard the subtraction: when the head is unknown (LatestBlock == 0) or the chain is
		// younger than the depth, LatestBlock-ethCallArchiveBlockDepth would underflow (uint64) and force
		// archive for EVERY eth_call. Negative parsedBlock values are latest/pending sentinels, never
		// historical, so they are excluded too.
		if jsonRPC && msg.Method == "eth_call" && parsedBlock >= 0 &&
			extensionInfo.LatestBlock > ethCallArchiveBlockDepth &&
			uint64(parsedBlock) < extensionInfo.LatestBlock-ethCallArchiveBlockDepth {
			utils.FormatInfo("adding extension requirement to archive since block is 127 before lastest block")
			// change to archive. The router asks for it, not the caller, so a fleet without an
			// archive node serves the call without it and does not report it back (MAG-3935).
			extensionInfo.RouterExtensions = append(extensionInfo.RouterExtensions, extensionslib.ArchiveExtension)
		}

		// What this element adds to a batch's earliest block. RequestedBlock reads an earliest block
		// of 0 as "unset", so an element at block 0, the chain's first block, joins it as
		// EARLIEST_BLOCK, as a range lower bound of 0 does in foldParsedEarliest. Kept as 0, it
		// either lowered the earliest block to "unset" or lost to a "latest"-style sentinel, and
		// the archive rule judged the batch without its genesis element.
		elementEarliest := parsedBlock
		if jsonRPC && isBatch && elementEarliest == 0 {
			elementEarliest = spectypes.EARLIEST_BLOCK
		}

		// The earliest block starts at the first element that names a block, not at the "unset" 0:
		// CompareRequestedBlockInBatch only lowers it, and 0 made every later combination come out
		// 0, so RequestedBlock reported the newest block as the earliest and the archive rule never
		// saw a batch's deep element (MAG-4242). An element that names no block (eth_chainId) does
		// not decide the batch's block at all; see requestedBlockFold (MAG-4381).
		blockFold.add(parsedBlock, elementEarliest, parsedInput, overwriteReqBlock == "" && apiNamesNoBlock(apiCont.api))

		if idx == 0 {
			// on the first entry store them.
			api = apiCont.api
			apiCollection = apiCollectionForMessage
		} else {
			// on next entries we need to compare to existing data
			if api == nil {
				utils.FormatFatal("invalid parsing, api is nil", nil)
			}
			// on a batch request we need to do the following:
			// 1. create a new api object, since it's not a single one
			// 2. we need to add the compute units
			// 3. we need to set the requested block to be the latest of them all or not_applicable
			// 4. we need to take the most comprehensive apiCollection (addon)
			// 5. take the strictest category
			if idx == 1 {
				batchName.WriteString(api.Name)
			}
			batchName.WriteString(SEP)
			batchName.WriteString(apiCont.api.Name)
			category := api.GetCategory()
			category = category.Combine(apiCont.api.GetCategory())
			if apiCollectionForMessage.CollectionData.AddOn != "" && apiCollectionForMessage.CollectionData.AddOn != apiCollection.CollectionData.AddOn {
				if apiCollection.CollectionData.AddOn != "" {
					return nil, apip.withRequestWrites(utils.FormatError("unable to parse batch request with api from multiple addons", ErrBatchSpansAddOns,
						utils.Attribute{Key: "first addon", Value: apiCollection.CollectionData.AddOn},
						utils.Attribute{Key: "second addon", Value: apiCollectionForMessage.CollectionData.AddOn}), msgs, connectionType, internalPath)
				}
				apiCollection = apiCollectionForMessage // overwrite apiColleciton to take the addon
			}
			api = &spectypes.Api{
				Enabled:      api.Enabled && apiCont.api.Enabled,
				ComputeUnits: api.ComputeUnits + apiCont.api.ComputeUnits,
				Category:     category,
				BlockParsing: spectypes.BlockParser{
					ParserArg:    []string{},
					ParserFunc:   spectypes.PARSER_FUNC_EMPTY,
					DefaultValue: "",
					Encoding:     "",
				},
			}
		}
	}
	latestRequestedBlock, earliestRequestedBlock := blockFold.blocks()
	if batchName.Len() > 0 {
		api.Name = batchName.String() // the api built above for the batch, never the spec's own
	}

	return &rpcMessageWalk{
		api: api, collection: apiCollection, latest: latestRequestedBlock,
		earliest: earliestRequestedBlock, hashes: blockHashes, usedDefault: parsedDefault, blockless: blockFold.skippedBlocklessElement(),
		elements: elements,
	}, nil
}

// newRPCBatchChainMessage shares the batch envelope while callers retain their interface
// directive policy. Tendermint needs its singleton directive for local unsubscribe_all;
// JSON-RPC batches retain no standalone directive (MAG-4924).
func newRPCBatchChainMessage(serviceApi *spectypes.Api, requestedBlock, earliestRequestedBlock int64, hashes []string, msgs []rpcInterfaceMessages.JsonrpcMessage, collection *spectypes.ApiCollection, usedDefault bool, baseMessage chainproxy.BaseMessage, checkError func([]byte, int) (bool, string), checkBatch func([]byte, int) (bool, string, bool), directive *spectypes.ParseDirective) (*baseChainMessageContainer, error) {
	batch, err := rpcInterfaceMessages.NewBatchMessage(msgs)
	if err != nil {
		return nil, err
	}
	batch.BaseMessage = baseMessage
	return &baseChainMessageContainer{
		api: serviceApi, apiCollection: collection, latestRequestedBlock: requestedBlock,
		earliestRequestedBlock: earliestRequestedBlock, requestedBlockHashes: hashes,
		msg: &batch, resultErrorParsingMethod: checkError, batchResponseMethod: checkBatch,
		usedDefaultValue: usedDefault, parseDirective: directive,
	}, nil
}

// RequestWritesError is a request the router refused before any provider was asked (while parsing
// it, or as a subscription over HTTP, SubscriptionOverHTTPRefusal) that holds a write: Writes says,
// per request in the client's order, which is one (a single request has one entry). The listener's
// refusal states the outcome every reply to a write states (Part I R-C, "A refused batch gets one
// JSON-RPC error object ... with data.write_outcome: not_sent when it holds a write;
// Lava-Write-Outcome then carries one value per element"): not_sent, since no byte of it left the
// router. It is the error it wraps.
type RequestWritesError struct {
	Writes []bool
	err    error
}

func (e *RequestWritesError) Error() string { return e.err.Error() }

func (e *RequestWritesError) Unwrap() error { return e.err }

// withRequestWrites is err, a refusal of msgs, as a RequestWritesError when the spec makes any of msgs
// a write (Category.Stateful CONSISTENCY_SELECT_ALL_PROVIDERS), looked up under the key the walk reads
// each with, a method the spec switches off included; err itself otherwise. A method the spec does
// not list is no write (Part I section 1, "Unknown methods").
func (apip *BaseChainParser) withRequestWrites(err error, msgs []rpcInterfaceMessages.JsonrpcMessage, connectionType, internalPath string) error {
	writes := make([]bool, len(msgs))
	anyWrite := false
	for idx := range msgs {
		api, _, ok := apip.specEntry(ApiKey{Name: msgs[idx].Method, ConnectionType: connectionType, InternalPath: internalPath})
		if ok && api.GetCategory().Stateful == common.CONSISTENCY_SELECT_ALL_PROVIDERS {
			writes[idx], anyWrite = true, true
		}
	}
	if !anyWrite {
		return err
	}
	return &RequestWritesError{Writes: writes, err: err}
}
