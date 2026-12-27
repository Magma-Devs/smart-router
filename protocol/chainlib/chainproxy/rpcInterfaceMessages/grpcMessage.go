package rpcInterfaceMessages

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/goccy/go-json"

	"github.com/fullstorydev/grpcurl"
	"github.com/gogo/status"
	"github.com/golang/protobuf/proto"
	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/dynamic"
	"github.com/jhump/protoreflect/grpcreflect"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	dyncodec "github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy/dyncodec"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/parser"
	"github.com/magma-Devs/smart-router/utils"

	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

type GrpcMessage struct {
	Msg        []byte
	Path       string
	methodDesc *desc.MethodDescriptor
	formatter  grpcurl.Formatter

	Registry *dyncodec.Registry
	Codec    *dyncodec.Codec
	chainproxy.BaseMessage

	// OnUnreadBlock, when set, is told why the request's block could not be read for want of a
	// method definition (dyncodec.Registry.UnreadBlockReason), for the per-chain counter (MAG-4563).
	OnUnreadBlock func(reason string)
	// chainRows is the chain's gRPC list (MAG-5186), nil on a chain without one (SetChainFamily).
	chainRows *grpcChainRows
}

// get msg hash byte array containing all the relevant information for a unique request. (headers / api / params)
func (gm *GrpcMessage) GetRawRequestHash() ([]byte, error) {
	return rawRequestHash("jsonRpc", gm.GetHeaders(), gm.Path, gm.Msg)
}

// CheckResponseError reports whether a gRPC reply is a node error. A status other than OK is one,
// with no message: the sender reads the node's status message itself. The one exception is a
// contract query whose contract run failed, whose message is the contract's text
// (contractQueryFailure). An OK reply is a success, unless it is a BroadcastTx reply refusing
// the transaction (checkGRPCBroadcast, MAG-5323).
func (jm GrpcMessage) CheckResponseError(data []byte, httpStatusCode int) (hasError bool, errorMessage string) {
	// grpc status code different than OK or 0 is a node error.
	if httpStatusCode != 0 && httpStatusCode != http.StatusOK {
		if message, isContractQueryFailure := jm.contractQueryFailure(data, httpStatusCode); isContractQueryFailure {
			return true, message
		}
		return true, ""
	}
	switch strings.TrimPrefix(jm.Path, "/") {
	case CosmosGRPCBroadcastMethod:
		// Code 19 (already in the mempool) stays a refusal here, so the broadcast waits for a
		// sibling that takes the transaction (#769); the router reads it as accepted afterwards.
		if _, ok := ReadCosmosBroadcastTx(data); !ok {
			return true, "write reply does not decode as BroadcastTxResponse"
		}
	case "sui.rpc.v2.TransactionExecutionService/ExecuteTransaction":
		if jm.IsChainListWrite() && !ProtoWireFields(data, func(protowire.Number, protowire.Type, uint64, []byte) {}) {
			return true, "write reply does not decode as ExecuteTransactionResponse"
		}
	}
	return checkGRPCBroadcast(jm.Path, data)
}

// cosmWasmSmartQueryMethod is wasmd's smart query on gRPC.
const cosmWasmSmartQueryMethod = "cosmwasm.wasm.v1.Query/SmartContractState"

// secretContractQueryMethod is Secret Network's contract query on gRPC.
const secretContractQueryMethod = "secret.compute.v1beta1.Query/QuerySecretContract"

// contractQueryFailure writes a contract query's UNKNOWN status whose message is the chain's error
// for a contract run that failed as common.ContractQueryFailureMessage, so the registry reads it as
// the contract's text and never as the node's: wasmd's on its smart query (common.CosmWasmQueryFailure)
// and Secret Network's on its contract query (common.SecretContractQueryFailure). Neither registers a
// gRPC code, so both arrive as UNKNOWN. data is the router's rendering of the status
// (routersession.GRPCNodeErrorResponse). Any other method, status or message keeps the empty message,
// and the sender reads the node's status message as before.
func (jm GrpcMessage) contractQueryFailure(data []byte, grpcCode int) (string, bool) {
	if grpcCode != int(codes.Unknown) {
		return "", false
	}
	var runFailed func(string) bool
	switch strings.TrimPrefix(jm.Path, "/") {
	case cosmWasmSmartQueryMethod:
		runFailed = common.CosmWasmQueryFailure
	case secretContractQueryMethod:
		runFailed = common.SecretContractQueryFailure
	default:
		return "", false
	}
	var rendered struct {
		ErrorMessage string `json:"error_message"`
	}
	if json.Unmarshal(data, &rendered) != nil || !runFailed(rendered.ErrorMessage) {
		return "", false
	}
	return common.ContractQueryFailureMessage(rendered.ErrorMessage), true
}

// GetParams will be deprecated after we remove old client
// Currently needed because of parser.RPCInput interface
func (gm GrpcMessage) GetParams() interface{} {
	if len(gm.Msg) > 0 {
		if gm.Msg[0] == '{' || gm.Msg[0] == '[' {
			var parsedData interface{}
			err := json.Unmarshal(gm.Msg, &parsedData)
			if err != nil {
				utils.FormatError("failed to unmarshal GetParams", err)
				return nil
			}
			return parsedData
		}
	}
	parsedData, err := gm.dynamicResolve()
	if err != nil {
		// A block the router cannot read for want of a method definition is counted per chain
		// with its reason, and logged at debug: it happens on every such request until a
		// definition arrives (MAG-4563). Any other failure stays an error.
		if reason := gm.Registry.UnreadBlockReason(gm.methodName(), err); reason != "" {
			utils.FormatDebug("gRPC request block unread: no method definition",
				utils.LogAttr("reason", reason),
				utils.LogAttr("method", gm.Path),
				utils.LogAttr("error", err.Error()))
			if gm.OnUnreadBlock != nil {
				gm.OnUnreadBlock(reason)
			}
			return nil
		}
		utils.FormatError("failed to dynamicResolve", err)
		return nil
	}
	return parsedData
}

// decodeRequestBody decodes a binary request body into msg. It is a variable so a test can stand in
// a decoder that fails in any way a decoder can.
var decodeRequestBody = func(codec *dyncodec.Codec, body []byte, msg *dynamicpb.Message) error {
	return codec.UnmarshalProto(body, msg)
}

// methodName is the full name of the request's method, as its descriptor is looked up.
func (gm GrpcMessage) methodName() protoreflect.FullName {
	return protoreflect.FullName(strings.ReplaceAll(gm.Path, "/", "."))
}

// dynamicResolve decodes the request body with its method's descriptor and returns it as JSON
// values. A body that does not decode is an error, whichever way the decoding fails, so the
// request's block is NOT_APPLICABLE and the request goes on instead of stopping the handler.
func (gm GrpcMessage) dynamicResolve() (parsedData interface{}, err error) {
	defer func() {
		if failure := recover(); failure != nil {
			parsedData, err = nil, fmt.Errorf("the request body does not decode as %s: %v", gm.Path, failure)
		}
	}()
	md, err := gm.Registry.FindDescriptorByName(gm.methodName())
	if err != nil {
		return nil, err
	}
	msg := dynamicpb.NewMessage(md.(protoreflect.MethodDescriptor).Input())
	err = decodeRequestBody(gm.Codec, gm.Msg, msg)
	if err != nil {
		return nil, err
	}
	jsonMsg, err := gm.Codec.MarshalProtoJSON(msg)
	if err != nil {
		return nil, err
	}
	err = json.Unmarshal(jsonMsg, &parsedData)
	if err != nil {
		return nil, err
	}

	return parsedData, nil
}

// GetResult will be deprecated after we remove old client
// Currently needed because of parser.RPCInput interface
func (gm GrpcMessage) GetResult() json.RawMessage {
	return nil
}

func (gm GrpcMessage) GetMethod() string {
	return gm.Path
}

func (gm GrpcMessage) GetID() json.RawMessage {
	return nil
}

func (gm GrpcMessage) GetError() *rpcclient.JsonError {
	return nil
}

func (gm GrpcMessage) NewParsableRPCInput(input json.RawMessage) (parser.RPCInput, error) {
	msgFactory := dynamic.NewMessageFactoryWithDefaults()
	if gm.methodDesc == nil {
		return nil, utils.FormatError("does not have a methodDescriptor set in grpcMessage", nil)
	}
	msg := msgFactory.NewMessage(gm.methodDesc.GetOutputType())
	if err := proto.Unmarshal(input, msg); err != nil {
		return nil, utils.FormatError("failed to unmarshal input", err)
	}

	formattedInput, err := gm.formatter(msg)
	if err != nil {
		return nil, utils.FormatError("m.formatter(msg)", err)
	}
	return ParsableRPCInput{Result: []byte(formattedInput)}, nil
}

func (gm *GrpcMessage) SetParsingData(methodDesc *desc.MethodDescriptor, formatter grpcurl.Formatter) {
	gm.formatter = formatter
	gm.methodDesc = methodDesc
}

// WithParsingData is a copy of gm that carries methodDesc and formatter for parsing a reply
// (NewParsableRPCInput), gm itself unchanged. A request answered by several providers at once, a
// write sent to every provider or a cross-validated read, shares one message across its relay
// goroutines, and each parses its own reply with its own connection's descriptor: SetParsingData on
// the shared message was a data race (MAG-5680).
func (gm *GrpcMessage) WithParsingData(methodDesc *desc.MethodDescriptor, formatter grpcurl.Formatter) *GrpcMessage {
	parsing := *gm
	parsing.methodDesc, parsing.formatter = methodDesc, formatter
	return &parsing
}

type ServerSource struct {
	Client *grpcreflect.Client
}

func DescriptorSourceFromServer(refClient *grpcreflect.Client) grpcurl.DescriptorSource {
	return ServerSource{Client: refClient}
}

func (ss ServerSource) ListServices() ([]string, error) {
	svcs, err := ss.Client.ListServices()
	return svcs, ReflectionSupport(err)
}

func (ss ServerSource) FindSymbol(fullyQualifiedName string) (desc.Descriptor, error) {
	file, err := ss.Client.FileContainingSymbol(fullyQualifiedName)
	if err != nil {
		return nil, ReflectionSupport(err)
	}
	d := file.FindSymbol(fullyQualifiedName)
	if d == nil {
		return nil, utils.FormatError("Symbol not found", fmt.Errorf("missing symbol: %s", fullyQualifiedName))
	}
	return d, nil
}

func (ss ServerSource) AllExtensionsForType(typeName string) ([]*desc.FieldDescriptor, error) {
	var exts []*desc.FieldDescriptor
	nums, err := ss.Client.AllExtensionNumbersForType(typeName)
	if err != nil {
		return nil, ReflectionSupport(err)
	}
	for _, fieldNum := range nums {
		ext, err := ss.Client.ResolveExtension(typeName, fieldNum)
		if err != nil {
			return nil, ReflectionSupport(err)
		}
		exts = append(exts, ext)
	}
	return exts, nil
}

// ReflectionSupport names a lookup the node answered Unimplemented: it serves no reflection. It logs
// nothing: a node that serves no reflection is a supported configuration ("file" and "hybrid"), and
// its callers decide what the failed lookup means and log that.
func ReflectionSupport(err error) error {
	if err == nil {
		return nil
	}
	if stat, ok := status.FromError(err); ok && stat.Code() == codes.Unimplemented {
		return utils.FormatErrorSilent("server does not support the reflection API", err)
	}
	return err
}

func ParseSymbol(svcAndMethod string) (string, string) {
	pos := strings.LastIndex(svcAndMethod, "/")
	if pos < 0 {
		pos = strings.LastIndex(svcAndMethod, ".")
		if pos < 0 {
			return "", ""
		}
	}
	return svcAndMethod[:pos], svcAndMethod[pos+1:]
}
