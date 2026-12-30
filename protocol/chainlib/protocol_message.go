package chainlib

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/magma-Devs/smart-router/protocol/chainlib/cacheformat"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

type BaseProtocolMessage struct {
	ChainMessage
	directiveHeaders map[string]string
	relayRequestData *pairingtypes.RelayPrivateData
	userData         common.UserData
	// extensionsNotTaken are the extensions a request that holds a write would have taken, named by
	// its router-extension or added by the router, and was parsed without (SetExtensionsNotTaken).
	extensionsNotTaken []string
	// partParser parses a part of this request, a body made of some of its batch's requests, as the
	// request itself was parsed: the same url, headers and directives (SetPartParser).
	partParser PartParser
	// cacheKey memoises HashCacheRequest. The cache lookup and the cache write of one relay run on
	// different goroutines and must agree on the key, so it is computed once, from the request as
	// it was first asked for, and the same key is handed to both (MAG-4242).
	cacheKey cacheKeyMemo
	// cacheSpelling memoises CacheKeySpelling, which each attempt's lookup asks for on a router
	// that counts spellings. It stays nil on any other router.
	cacheSpelling atomic.Pointer[cacheSpellingMemo]
}

type cacheKeyMemo struct {
	once      sync.Once
	chainId   string
	key       []byte
	formatter func([]byte) []byte
	err       error
}

type cacheSpellingMemo struct {
	chainId string
	found   cacheformat.Spelling
	key     []byte
}

func (bpm *BaseProtocolMessage) IsDefaultApi() bool {
	api := bpm.GetApi()
	return strings.HasPrefix(api.Name, DefaultApiName) && api.BlockParsing.ParserFunc == spectypes.PARSER_FUNC_DEFAULT
}

func (bpm *BaseProtocolMessage) GetUserData() common.UserData {
	return bpm.userData
}

func (bpm *BaseProtocolMessage) GetDirectiveHeaders() map[string]string {
	return bpm.directiveHeaders
}

func (bpm *BaseProtocolMessage) RelayPrivateData() *pairingtypes.RelayPrivateData {
	return bpm.relayRequestData
}

func (bpm *BaseProtocolMessage) HashCacheRequest(chainId string) ([]byte, func([]byte) []byte, error) {
	bpm.cacheKey.once.Do(func() {
		bpm.cacheKey.chainId = chainId
		bpm.cacheKey.key, bpm.cacheKey.formatter, bpm.cacheKey.err = hashCacheRequest(bpm.relayRequestData, chainId, bpm.requestedExtensions())
	})
	if bpm.cacheKey.chainId != chainId {
		// A message belongs to one chain. A second chain id is a caller's mistake, answered fresh
		// rather than with another chain's key.
		return hashCacheRequest(bpm.relayRequestData, chainId, bpm.requestedExtensions())
	}
	return bpm.cacheKey.key, bpm.cacheKey.formatter, bpm.cacheKey.err
}

// CacheKeySpelling is CacheKeySpelling for this message, read once and kept. Two attempts that
// ask at once may both read; they read the same, and the first to finish is kept.
func (bpm *BaseProtocolMessage) CacheKeySpelling(chainId string) (cacheformat.Spelling, []byte) {
	if memo := bpm.cacheSpelling.Load(); memo != nil && memo.chainId == chainId {
		return memo.found, memo.key
	}
	// As in HashCacheRequest: the first chain id asked for is kept, a second is answered fresh.
	memo := &cacheSpellingMemo{chainId: chainId}
	memo.found, memo.key = cacheKeySpelling(bpm.relayRequestData, chainId, bpm.requestedExtensions())
	bpm.cacheSpelling.CompareAndSwap(nil, memo)
	return memo.found, memo.key
}

// requestedExtensions names, sorted and comma-separated, the extensions the client asked for with
// router-extension that the parser kept: those the request takes and those no node here offers. It
// is "" when the client asked for none. The cache key holds it (hashCacheRequest), so it leaves out
// every name the parser drops (one the chain's spec does not define): such a request is sent as one
// without the header, and shares its entry.
//
// A request that asks for no extensions has an entry of its own, "none". Without archive, a node that
// keeps no old state can answer it, and that answer is not one for the callers who asked for nothing
// and whom the router sends to archive (MAG-6713).
func (bpm *BaseProtocolMessage) requestedExtensions() string {
	header := bpm.directiveHeaders[common.EXTENSION_OVERRIDE_HEADER_NAME]
	if common.AsksForNoExtensions(header) {
		return common.NoExtensions
	}
	asked := common.RequestedExtensionNames(header)
	if len(asked) == 0 {
		return ""
	}
	kept := slices.Concat(common.GetExtensionNames(bpm.GetExtensions()), bpm.GetUnavailableExtensions())
	kept = slices.DeleteFunc(kept, func(name string) bool { return !slices.Contains(asked, name) })
	slices.Sort(kept)
	return strings.Join(slices.Compact(kept), ",")
}

// addMissingExtensions adds any extensions from updatedProtocolExtensions that are not in currentPrivateDataExtensions
func (bpm *BaseProtocolMessage) addMissingExtensions(updatedProtocolExtensions []*spectypes.Extension, currentPrivateDataExtensions []string) []string {
	// Create a map for O(1) lookups
	existingExtensions := make(map[string]struct{}, len(currentPrivateDataExtensions))
	for _, ext := range currentPrivateDataExtensions {
		existingExtensions[ext] = struct{}{}
	}

	// Add missing extensions
	for _, ext := range updatedProtocolExtensions {
		if _, exists := existingExtensions[ext.Name]; !exists {
			currentPrivateDataExtensions = append(currentPrivateDataExtensions, ext.Name)
			if len(updatedProtocolExtensions) == len(currentPrivateDataExtensions) {
				break
			}
		}
	}
	return currentPrivateDataExtensions
}

// UpdateEarliestAndValidateExtensionRules rewrites RelayPrivateData().Extensions in place. Call it
// only on a message whose cache key has not been asked for yet (a freshly re-parsed one, as
// updateProtocolMessageIfNeededWithNewEarliestData does): HashCacheRequest memoises the key, and a
// message rewritten after its first HashCacheRequest would keep handing out the old key.
func (bpm *BaseProtocolMessage) UpdateEarliestAndValidateExtensionRules(extensionParser *extensionslib.ExtensionParser, earliestBlockHashRequested int64, addon string, seenBlock int64) bool {
	if earliestBlockHashRequested >= 0 {
		success := bpm.UpdateEarliestInMessage(earliestBlockHashRequested)
		// check if we successfully updated the earliest block in the message. The rules add nothing to a
		// request that asks for no extensions.
		if success && !common.AsksForNoExtensions(bpm.directiveHeaders[common.EXTENSION_OVERRIDE_HEADER_NAME]) {
			// parse the extensions for the new updated earliest block
			extensionParser.ExtensionParsing(addon, bpm, uint64(seenBlock))
			updatedProtocolExtensions := bpm.GetExtensions()
			currentPrivateDataExtensions := bpm.RelayPrivateData().Extensions
			utils.FormatTrace("[Archive Debug] Trying to add extensions", utils.LogAttr("currentProtocolExtensions", updatedProtocolExtensions), utils.LogAttr("currentPrivateDataExtensions", currentPrivateDataExtensions))
			if len(updatedProtocolExtensions) > len(currentPrivateDataExtensions) {
				// we need to add the missing extension to the private data.
				currentPrivateDataExtensions = bpm.addMissingExtensions(updatedProtocolExtensions, currentPrivateDataExtensions)
				bpm.RelayPrivateData().Extensions = currentPrivateDataExtensions
				utils.FormatTrace("[Archive Debug] After Swap", utils.LogAttr("bpm.RelayPrivateData().Extensions", bpm.RelayPrivateData().Extensions))
				return true
			}
		}
	}
	return false
}

// GetBlockedProviders returns every provider the caller excluded with router-providers-block.
//
// There is no cap on the count (MAG-3080). One used to silently drop the WHOLE list at three or
// more names, so the request could land on exactly the providers the caller excluded. Nothing
// needs the cap: the operator owns the provider set, and a list that excludes every provider
// fails that caller's request — the exclusion holds through the backup tier and the blocked-list
// fallback — rather than serving one of them.
//
// Entries are trimmed, so "a, b" excludes b rather than a " b" that matches nothing.
func (bpm *BaseProtocolMessage) GetBlockedProviders() []string {
	if bpm.directiveHeaders == nil {
		return nil
	}
	blockedProviders, ok := bpm.directiveHeaders[common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME]
	if !ok {
		return nil
	}
	var blockProviders []string
	for _, provider := range strings.Split(blockedProviders, ",") {
		if provider = strings.TrimSpace(provider); provider != "" {
			blockProviders = append(blockProviders, provider)
		}
	}
	return blockProviders
}

func NewProtocolMessage(chainMessage ChainMessage, directiveHeaders map[string]string, relayRequestData *pairingtypes.RelayPrivateData, dappId, clientIp string) ProtocolMessage {
	return &BaseProtocolMessage{
		ChainMessage:     chainMessage,
		directiveHeaders: directiveHeaders,
		relayRequestData: relayRequestData,
		userData:         common.UserData{DappId: dappId, ClientIp: clientIp},
	}
}

// SetExtensionsNotTaken records the extensions a request that holds a write would have taken, named
// by its router-extension or added by the router, and was parsed without (MAG-5232).
func SetExtensionsNotTaken(protocolMessage ProtocolMessage, names []string) {
	if bpm, ok := protocolMessage.(*BaseProtocolMessage); ok {
		bpm.extensionsNotTaken = names
	}
}

// ExtensionsNotTaken is what SetExtensionsNotTaken recorded: nil when nothing was.
func ExtensionsNotTaken(protocolMessage ProtocolMessage) []string {
	if bpm, ok := protocolMessage.(*BaseProtocolMessage); ok {
		return bpm.extensionsNotTaken
	}
	return nil
}

// CacheKeySpeller is a message that reads how its own request is spelled. Every message the
// router parses is one (BaseProtocolMessage).
type CacheKeySpeller interface {
	CacheKeySpelling(chainId string) (found cacheformat.Spelling, plainKey []byte)
}

// CacheKeySpelling reads how the request of a message is spelled: the spellings that give it a
// cache key of its own, and the key HashCacheRequest would return for it written the plain way,
// nil when that is the key it has. A router run with --additional-cache-metrics counts them; it
// changes no key. A message that is no CacheKeySpeller reads as plain.
func CacheKeySpelling(protocolMessage ProtocolMessage, chainId string) (found cacheformat.Spelling, plainKey []byte) {
	if speller, ok := protocolMessage.(CacheKeySpeller); ok {
		return speller.CacheKeySpelling(chainId)
	}
	return 0, nil
}

// PartParser parses body, a part of a request (some of its batch's requests), as the request itself
// was parsed.
type PartParser func(ctx context.Context, body []byte) (ProtocolMessage, error)

// SetPartParser records how the parts of a JSON-RPC or Tendermint RPC batch that holds a write and a
// read are parsed, so the router can send its reads and its writes each by their own rules (MAG-5279
// item 3).
func SetPartParser(protocolMessage ProtocolMessage, parser PartParser) {
	if bpm, ok := protocolMessage.(*BaseProtocolMessage); ok {
		bpm.partParser = parser
	}
}

// PartParserOf is what SetPartParser recorded: nil when nothing was.
func PartParserOf(protocolMessage ProtocolMessage) PartParser {
	if bpm, ok := protocolMessage.(*BaseProtocolMessage); ok {
		return bpm.partParser
	}
	return nil
}

// ErrInvalidCrossValidationHeaders marks the caller's cross-validation headers the router cannot use:
// one of the two missing, a value that is not a positive integer, or a threshold above the
// participants. The REST listener refuses such a request with 400 and REQUEST_REFUSED (MAG-5255).
var ErrInvalidCrossValidationHeaders = errors.New("invalid cross-validation headers")

// ErrInvalidCrossValidationGroups marks a router-cross-validation-groups header the router cannot
// use: one that names no group, or one sent on a request that is not cross-validated (MAG-6214).
// Such an error is an ErrInvalidCrossValidationHeaders too. The REST listener reads this one first,
// so its 400 names the groups header and does not send the caller to fix two numbers that may be
// right.
var ErrInvalidCrossValidationGroups = errors.New("invalid cross-validation groups header")

// ErrInvalidCrossValidationCompareField marks a router-cross-validation-compare-field header the router
// cannot use: a value that is not a field path, or one sent on a request whose reply has no such field to
// compare (gRPC, a batch) or that is not cross-validated (MAG-6645). Like the groups error, it is an
// ErrInvalidCrossValidationHeaders too, and the REST listener reads it first.
var ErrInvalidCrossValidationCompareField = errors.New("invalid cross-validation compare-field header")

// crossValidationCompareFieldMaxLength bounds the path: it is the caller's text, and the reply header and
// the log lines repeat it.
const crossValidationCompareFieldMaxLength = 128

// ErrCrossValidationHeadersAskTooMuch marks a cross-validated request the router refused before asking
// any provider because the cross-validation its caller's own headers ask for is more than the providers
// the router holds for it could staff even with every one of them in rotation, while the providers in
// rotation can staff what the operator's policy gives it without them, or the request would not be
// cross-validated without them at all (MAG-6223). The caller's headers are its to fix, so every
// interface refuses it as a request the caller must fix (refusedRequestMessage): 400 REQUEST_REFUSED,
// INVALID_ARGUMENT on gRPC. A request the providers cannot staff even without the caller's headers, or
// that fails only because providers are out of rotation now, is not one: it keeps 503 NO_PROVIDERS,
// UNAVAILABLE on gRPC.
var ErrCrossValidationHeadersAskTooMuch = errors.New("the cross-validation the caller's headers ask for cannot be staffed")

// CrossValidationHeadersAskTooMuchMessage is the sentence every interface answers an
// ErrCrossValidationHeadersAskTooMuch with.
const CrossValidationHeadersAskTooMuchMessage = "The cross-validation headers ask for more providers or provider groups than can serve this request: lower router-cross-validation-max-participants or router-cross-validation-agreement-threshold, or name more groups in router-cross-validation-groups."

// CrossValidationHeadersAskTooMuch marks err, the capacity guard's refusal of a request, as an
// ErrCrossValidationHeadersAskTooMuch. Its text and everything it wraps are err's.
func CrossValidationHeadersAskTooMuch(err error) error {
	if err == nil {
		return nil
	}
	return crossValidationHeadersAskTooMuch{err: err}
}

type crossValidationHeadersAskTooMuch struct {
	err error
}

func (e crossValidationHeadersAskTooMuch) Error() string { return e.err.Error() }

func (e crossValidationHeadersAskTooMuch) Unwrap() error { return e.err }

func (e crossValidationHeadersAskTooMuch) Is(target error) bool {
	return target == ErrCrossValidationHeadersAskTooMuch
}

// crossValidationHeaderError is one reason the caller's cross-validation headers cannot be used,
// worded as before: a refusal of a value the caller must fix (common.NewCallerRefusal), which the
// gRPC listener answers INVALID_ARGUMENT, and an ErrInvalidCrossValidationHeaders, which
// the REST listener answers 400 REQUEST_REFUSED (MAG-5255).
func crossValidationHeaderError(text string) error {
	return invalidCrossValidationHeader{refusal: common.NewCallerRefusal(text)}
}

// crossValidationGroupsHeaderError is crossValidationHeaderError for the groups header: it is an
// ErrInvalidCrossValidationGroups as well.
func crossValidationGroupsHeaderError(text string) error {
	return invalidCrossValidationHeader{refusal: common.NewCallerRefusal(text), header: ErrInvalidCrossValidationGroups}
}

// crossValidationCompareFieldHeaderError is crossValidationHeaderError for the compare-field header: it is
// an ErrInvalidCrossValidationCompareField as well.
func crossValidationCompareFieldHeaderError(text string) error {
	return invalidCrossValidationHeader{refusal: common.NewCallerRefusal(text), header: ErrInvalidCrossValidationCompareField}
}

// invalidCrossValidationHeader is crossValidationHeaderError's error. It is not a
// common.RouterSentence itself, so the sentence a listener finds is the caller refusal it wraps.
// header is the error of the one header the caller must fix, when that is the groups or the compare-field
// header; nil for the two numbers.
type invalidCrossValidationHeader struct {
	refusal error
	header  error
}

func (e invalidCrossValidationHeader) Error() string { return e.refusal.Error() }

func (e invalidCrossValidationHeader) Unwrap() error { return e.refusal }

func (e invalidCrossValidationHeader) Is(target error) bool {
	return target == ErrInvalidCrossValidationHeaders || (e.header != nil && target == e.header)
}

// GetCrossValidationParameters parses cross-validation headers from the request.
// Returns (params, headersPresent, error).
// - headersPresent is true if any cross-validation header was found (used by state machine to set Selection)
// - error is returned if headers are present but invalid
func (bpm *BaseProtocolMessage) GetCrossValidationParameters() (common.CrossValidationParams, bool, error) {
	var maxParticipants, agreementThreshold int
	var err error

	// Check if max-participants header is present
	maxParticipantsStr, maxPresent := bpm.directiveHeaders[common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS]
	// Check if agreement-threshold header is present
	agreementThresholdStr, thresholdPresent := bpm.directiveHeaders[common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD]

	// If no cross-validation headers are present, return defaults with headersPresent=false
	if !maxPresent && !thresholdPresent {
		return common.DefaultCrossValidationParams, false, nil
	}

	// At least one header is present - parse and validate both
	if maxPresent {
		maxParticipants, err = strconv.Atoi(maxParticipantsStr)
		if err != nil || maxParticipants < 1 {
			return common.CrossValidationParams{}, true, crossValidationHeaderError("invalid cross-validation max-participants: must be a positive integer")
		}
	} else {
		return common.CrossValidationParams{}, true, crossValidationHeaderError("cross-validation max-participants header is required when using cross-validation")
	}

	if thresholdPresent {
		agreementThreshold, err = strconv.Atoi(agreementThresholdStr)
		if err != nil || agreementThreshold < 1 {
			return common.CrossValidationParams{}, true, crossValidationHeaderError("invalid cross-validation agreement-threshold: must be a positive integer")
		}
	} else {
		return common.CrossValidationParams{}, true, crossValidationHeaderError("cross-validation agreement-threshold header is required when using cross-validation")
	}

	// Validate that agreementThreshold <= maxParticipants
	if agreementThreshold > maxParticipants {
		return common.CrossValidationParams{}, true, crossValidationHeaderError("cross-validation agreement-threshold cannot be greater than max-participants")
	}

	utils.FormatDebug("CrossValidation parameters parsed",
		utils.LogAttr("maxParticipants", maxParticipants),
		utils.LogAttr("agreementThreshold", agreementThreshold))

	return common.CrossValidationParams{
		MaxParticipants:    maxParticipants,
		AgreementThreshold: agreementThreshold,
		// There is no caller header for group diversity, so a header-driven request requires exactly one
		// group. Set MinGroups:1 explicitly to match DefaultCrossValidationParams — a zero here would mean
		// "0 groups required" to any consumer that compares against MinGroups without the >1 guard.
		MinGroups: 1,
	}, true, nil
}

// CrossValidationGroups returns the provider groups the caller named with
// router-cross-validation-groups, trimmed and without repeats, in the order given. present reports
// whether the header arrived at all. A header that names no group is an error: the caller asked
// for a filter and gave nothing to filter by.
func CrossValidationGroups(protocolMessage ProtocolMessage) (groups []string, present bool, err error) {
	value, present := protocolMessage.GetDirectiveHeaders()[common.CROSS_VALIDATION_HEADER_GROUPS]
	if !present {
		return nil, false, nil
	}
	seen := map[string]struct{}{}
	for _, group := range strings.Split(value, ",") {
		group = strings.TrimSpace(group)
		if _, repeated := seen[group]; group == "" || repeated {
			continue
		}
		seen[group] = struct{}{}
		groups = append(groups, group)
	}
	if len(groups) == 0 {
		return nil, true, crossValidationGroupsHeaderError("invalid cross-validation groups: name at least one provider group")
	}
	return groups, true, nil
}

// CrossValidationGroupsWithoutCrossValidationError is the refusal of a request that names provider
// groups and is not cross-validated: the groups header narrows a cross-validated request, and on
// any other request it would be a filter that filters nothing.
func CrossValidationGroupsWithoutCrossValidationError() error {
	return crossValidationGroupsHeaderError("cross-validation groups header requires a cross-validated request: send max-participants and agreement-threshold with it")
}

// CrossValidationCompareField returns the path of the reply field the caller named with
// router-cross-validation-compare-field: object keys separated by dots, from the top of the reply. present
// reports whether the header arrived at all. A path the router cannot use, and a request whose reply is not
// one JSON document (gRPC, a batch), is an error, so the whole reply is never compared in its place unseen. So is a
// JSON-RPC path outside result, which would compare what every reply holds.
func CrossValidationCompareField(protocolMessage ProtocolMessage) (field string, present bool, err error) {
	value, present := protocolMessage.GetDirectiveHeaders()[common.CROSS_VALIDATION_HEADER_COMPARE_FIELD]
	if !present {
		return "", false, nil
	}
	field = strings.TrimSpace(value)
	if !validCompareFieldPath(field) {
		return "", true, crossValidationCompareFieldHeaderError("invalid cross-validation compare-field: must be the path of one reply field, its keys separated by dots, such as result.hash")
	}
	if protocolMessage.IsBatch() {
		return "", true, crossValidationCompareFieldHeaderError("invalid cross-validation compare-field: a batch has no single reply field to compare")
	}
	if collection := protocolMessage.GetApiCollection(); collection != nil {
		switch collection.CollectionData.ApiInterface {
		case spectypes.APIInterfaceGrpc:
			return "", true, crossValidationCompareFieldHeaderError("invalid cross-validation compare-field: a gRPC reply has no JSON field to compare")
		case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC:
			// The rest of the envelope (jsonrpc, id) is the same in every reply: it would prove nothing.
			if first, _, _ := strings.Cut(field, "."); first != "result" {
				return "", true, crossValidationCompareFieldHeaderError("invalid cross-validation compare-field: on JSON-RPC and Tendermint RPC the path starts with result, such as result.hash")
			}
		}
	}
	return field, true, nil
}

// validCompareFieldPath reports whether path is printable ASCII without spaces, within
// crossValidationCompareFieldMaxLength, and has no empty key.
func validCompareFieldPath(path string) bool {
	if len(path) > crossValidationCompareFieldMaxLength {
		return false
	}
	for i := range len(path) {
		if path[i] <= ' ' || path[i] > '~' {
			return false
		}
	}
	return !slices.Contains(strings.Split(path, "."), "")
}

// CrossValidationCompareFieldWithoutCrossValidationError is the refusal of a request that names a field to
// compare and is not cross-validated: nothing would be compared.
func CrossValidationCompareFieldWithoutCrossValidationError() error {
	return crossValidationCompareFieldHeaderError("cross-validation compare-field header requires a cross-validated request: send max-participants and agreement-threshold with it")
}

type ProtocolMessage interface {
	ChainMessage
	GetDirectiveHeaders() map[string]string
	RelayPrivateData() *pairingtypes.RelayPrivateData
	HashCacheRequest(chainId string) ([]byte, func([]byte) []byte, error)
	GetBlockedProviders() []string
	GetUserData() common.UserData
	IsDefaultApi() bool
	UpdateEarliestAndValidateExtensionRules(extensionParser *extensionslib.ExtensionParser, earliestBlockHashRequested int64, addon string, seenBlock int64) bool
	// GetCrossValidationParameters returns (params, headersPresent, error)
	// headersPresent indicates if cross-validation headers were found (used to set Selection type)
	GetCrossValidationParameters() (common.CrossValidationParams, bool, error)
}
