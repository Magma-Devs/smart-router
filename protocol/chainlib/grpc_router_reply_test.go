package chainlib

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// requireGRPCRouterReply checks that st and trailer are a reply the router wrote itself (MAG-5131):
// status code, the router error's name in the Router-Error trailer and as the reason of the
// status's one google.rpc.ErrorInfo detail, whose domain is "smartrouter", and the request id in
// router-guid and in the detail's metadata. It returns the detail's metadata.
func requireGRPCRouterReply(t *testing.T, st *status.Status, trailer metadata.MD, code codes.Code, routerError RouterReplyCode) map[string]string {
	t.Helper()
	require.Equal(t, code, st.Code(), "%s", st.Message())
	require.Equal(t, []string{routerError.Name}, trailer.Get(common.ROUTER_ERROR_HEADER_NAME), "the router error in Router-Error")
	guid := trailer.Get(common.GUID_HEADER_NAME)
	require.Len(t, guid, 1, "the reply carries the request id")
	require.NotEmpty(t, guid[0])
	details := st.Details()
	require.Len(t, details, 1, "one detail, the router's ErrorInfo")
	info, ok := details[0].(*errdetails.ErrorInfo)
	require.True(t, ok, "an ErrorInfo detail, not %T", details[0])
	require.Equal(t, routerError.Name, info.GetReason())
	require.Equal(t, "smartrouter", info.GetDomain())
	require.Equal(t, guid[0], info.GetMetadata()["guid"], "the detail names the request id router-guid carries")
	return info.GetMetadata()
}

// requireNoGRPCRouterError checks that st and trailer are a node's reply the router passed on: no
// Router-Error trailer, and no ErrorInfo detail of the router's domain.
func requireNoGRPCRouterError(t *testing.T, st *status.Status, trailer metadata.MD) {
	t.Helper()
	require.Empty(t, trailer.Get(common.ROUTER_ERROR_HEADER_NAME), "a node's reply carries no router error")
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			require.NotEqual(t, "smartrouter", info.GetDomain(), "a node's reply carries no router error")
		}
	}
}

// grpcWriteApiName is the write of grpcParserWithAWrite's spec: a call it sends to every provider.
const grpcWriteApiName = "cosmos.tx.v1beta1.Service/BroadcastTx"

// grpcParserWithAWrite is a parser whose spec has the read unaryApiName and the write
// grpcWriteApiName (stateful 1, CONSISTENCY_SELECT_ALL_PROVIDERS).
func grpcParserWithAWrite(t *testing.T) *GrpcChainParser {
	t.Helper()
	var spec spectypes.Spec
	require.NoError(t, json.Unmarshal([]byte(`{
      "index": "SUIT", "name": "gRPC test", "enabled": true, "average_block_time": 1000,
      "api_collections": [{
        "enabled": true,
        "collection_data": {"api_interface": "grpc", "internal_path": "", "type": "", "add_on": ""},
        "apis": [
          {"name": "`+unaryApiName+`", "enabled": true, "compute_units": 10, "category": {"deterministic": true, "stateful": 0}},
          {"name": "`+grpcWriteApiName+`", "enabled": true, "compute_units": 10, "category": {"deterministic": false, "stateful": 1}}
        ]
      }]
    }`), &spec))
	parser, err := NewGrpcChainParser()
	require.NoError(t, err)
	parser.SetSpec(spec)
	return parser
}

// callGRPCListenerMethod makes one unary call of method through a gRPC listener in front of sender,
// and returns the client's status and trailer.
func callGRPCListenerMethod(t *testing.T, sender *recordingRelaySender, method string) (*status.Status, metadata.MD) {
	t.Helper()
	conn, err := grpc.NewClient(startTestGrpcListener(t, sender), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var reply []byte
	var trailer metadata.MD
	err = conn.Invoke(ctx, "/"+method, []byte("{}"), &reply, grpc.ForceCodec(grpcproxy.RawBytesCodec{}), grpc.WaitForReady(true), grpc.Trailer(&trailer))
	require.Error(t, err)
	st, ok := status.FromError(err)
	require.True(t, ok, "a gRPC status: %v", err)
	return st, trailer
}

// replyHeaders is a relay result that carries only the given reply headers, as name and value pairs.
func replyHeaders(pairs ...string) *common.RelayResult {
	result := &common.RelayResult{Reply: &pairingtypes.RelayReply{}}
	for i := 0; i+1 < len(pairs); i += 2 {
		result.Reply.Metadata = append(result.Reply.Metadata, pairingtypes.Metadata{Name: pairs[i], Value: pairs[i+1]})
	}
	return result
}

// testRouterFault is the router's own failure (common.RouterFault), as the relay sender marks one.
type testRouterFault struct{ error }

func (testRouterFault) RouterFault() {}

// Ticket test 14: every reply the gRPC listener writes itself for a failed relay names its router
// error in Router-Error and in an ErrorInfo detail on the status, with the request id in router-guid
// and in the detail, so support can find the request. One row per reply, in the order the listener
// reads them, each with the status the rulebook gives its router error (MAG-5131).
func TestGrpcChainListener_EveryRouterReplyNamesItsRouterErrorAndTheRequestID(t *testing.T) {
	notSent := func() *common.RelayResult { return replyHeaders(common.WRITE_OUTCOME_HEADER_NAME, "not_sent") }
	for _, tc := range []struct {
		name        string
		method      string
		result      *common.RelayResult
		err         error
		code        codes.Code
		routerError RouterReplyCode
		message     string
		info        map[string]string // the detail's metadata beside guid
	}{
		{
			name:        "a write whose outcome is unknown",
			method:      grpcWriteApiName,
			result:      replyHeaders(common.WRITE_OUTCOME_HEADER_NAME, "unknown", common.TX_HASH_HEADER_NAME, "C0FFEE"),
			err:         &common.GRPCWriteOutcomeUnknownError{Message: "OUTCOME_UNKNOWN: Status unknown - this transaction may have been broadcast. Look up C0FFEE before signing anything new."},
			code:        codes.Unknown,
			routerError: RouterReplyOutcomeUnknown,
			message:     "OUTCOME_UNKNOWN: Status unknown - this transaction may have been broadcast. Look up C0FFEE before signing anything new.",
			info:        map[string]string{"write_outcome": "unknown", "tx_hash": "C0FFEE"},
		},
		{
			name:        "a pinned provider name that is not configured",
			err:         fmt.Errorf("%w: %w", routersession.SelectedProviderNotConfiguredError, routersession.SelectedProviderUnavailableError),
			code:        codes.InvalidArgument,
			routerError: RouterReplyRequestRefused,
			message:     routersession.SelectedProviderNotConfiguredError.Error() + ".",
		},
		{
			name:        "a call type the router does not serve",
			err:         fmt.Errorf("failed relay, insufficient results ErrMsg: %w", common.UnservedGRPCCallError),
			code:        codes.Unimplemented,
			routerError: RouterReplyRequestRefused,
			message:     common.UnservedGRPCCallError.Error(),
		},
		{
			name:        "a method no provider describes",
			method:      grpcWriteApiName,
			result:      notSent(),
			err:         fmt.Errorf("%w: %w", common.GRPCMethodNotDescribedError, errors.New("no descriptor")),
			code:        codes.Unimplemented,
			routerError: RouterReplyRequestRefused,
			message:     common.GRPCMethodNotDescribedError.Error(),
			info:        map[string]string{"write_outcome": "not_sent"},
		},
		{
			name:        "a request the router could build for no provider",
			result:      replyHeaders(common.PROVIDER_ADDRESS_HEADER_NAME, "node-a"),
			err:         fmt.Errorf("%w: %w", common.GRPCRequestNotSentError, errors.New("reflection timed out")),
			code:        codes.Unavailable,
			routerError: RouterReplyNoProviders,
			message:     common.GRPCRequestNotSentError.Error(),
		},
		{
			name:        "every provider refused the connection",
			result:      &common.RelayResult{ClientFacing: &common.ClientFacingError{RouterErrorCode: common.RouterErrorConnectionRefused.Code}},
			err:         errors.New("failed relay, insufficient results ErrMsg: connection refused"),
			code:        codes.Unavailable,
			routerError: RouterReplyNoProviderAnswer,
			message:     "no provider answered the request",
		},
		{
			name:        "every provider timed out",
			result:      &common.RelayResult{ClientFacing: &common.ClientFacingError{TimedOut: true, Timeout: 30 * time.Second, RouterErrorCode: common.RouterErrorContextDeadline.Code}},
			err:         context.DeadlineExceeded,
			code:        codes.DeadlineExceeded,
			routerError: RouterReplyNoProviderAnswer,
			message:     "no provider answered within 30s",
		},
		{
			name: "a pinned provider that cannot be asked",
			err: common.WithRouterSentence("Selected provider not available",
				utils.FormatErrorSilent("Selected provider not available", routersession.SelectedProviderUnavailableError, utils.LogAttr("selectedProvider", "node-y"))),
			code:        codes.Unavailable,
			routerError: RouterReplyProviderUnavailable,
			message:     "Selected provider not available",
		},
		{
			name: "a pin on a provider the request's own router-providers-block names",
			err: common.WithRouterSentence("Selected provider cannot be retried",
				utils.FormatErrorSilent("Selected provider cannot be retried", routersession.SelectedProviderAlreadyFailedError, utils.LogAttr("provider", "node-y"))),
			code:        codes.Unavailable,
			routerError: RouterReplyProviderUnavailable,
			message:     "Selected provider cannot be retried",
		},
		{
			name:        "no provider can serve the request",
			err:         utils.FormatErrorSilent("failed relay", routersession.PairingListEmptyError),
			code:        codes.Unavailable,
			routerError: RouterReplyNoProviders,
			message:     routersession.PairingListEmptyError.Error(),
		},
		{
			name: "every endpoint too far behind the chain tip",
			err: common.WithRouterSentence("all endpoints failed consistency pre-validation",
				fmt.Errorf("all endpoints failed consistency pre-validation: %w", routersession.ConsistencyPreValidationError)),
			code:        codes.Unavailable,
			routerError: RouterReplyNoProviders,
			message:     "all endpoints failed consistency pre-validation",
		},
		{
			name:        "the pool emptied after a provider was asked",
			result:      replyHeaders(common.PROVIDER_ADDRESS_HEADER_NAME, "node-a"),
			err:         utils.FormatErrorSilent("failed relay", routersession.PairingListEmptyError),
			code:        codes.Unavailable,
			routerError: RouterReplyNoProviderAnswer,
			message:     routersession.PairingListEmptyError.Error(),
		},
		{
			name:        "providers were asked and none gave an answer the router could pass on",
			result:      replyHeaders(common.PROVIDER_ADDRESS_HEADER_NAME, "node-a,node-b"),
			err:         errors.New("failed relay, insufficient results ErrMsg: write: broken pipe"),
			code:        codes.Unavailable,
			routerError: RouterReplyNoProviderAnswer,
			message:     grpcRelayFailedMessage,
		},
		{
			name:        "the request's time ran out before any attempt came back",
			err:         fmt.Errorf("failed relay ErrMsg: %w", context.DeadlineExceeded),
			code:        codes.DeadlineExceeded,
			routerError: RouterReplyNoProviderAnswer,
			message:     grpcRelayFailedMessage,
		},
		{
			name:        "the router itself failed",
			err:         testRouterFault{errors.New("ProcessRelaySend channel closed unexpectedly")},
			code:        codes.Internal,
			routerError: RouterReplyRouterFault,
			message:     grpcRelayFailedMessage,
		},
		{
			name:        "a failure no rule reads, with no provider asked",
			err:         errors.New("failed relay ErrMsg: something the router did not expect"),
			code:        codes.Internal,
			routerError: RouterReplyRouterFault,
			message:     grpcRelayFailedMessage,
		},
		{
			name:        "a write that was not sent",
			method:      grpcWriteApiName,
			result:      notSent(),
			err:         common.WithRouterSentence("Selected provider not available", routersession.SelectedProviderUnavailableError),
			code:        codes.Unavailable,
			routerError: RouterReplyProviderUnavailable,
			message:     "Selected provider not available",
			info:        map[string]string{"write_outcome": "not_sent"},
		},
		{
			name:        "a value the caller must fix",
			err:         common.NewCallerRefusal("the value the caller sent cannot be used"),
			code:        codes.InvalidArgument,
			routerError: RouterReplyRequestRefused,
			message:     "the value the caller sent cannot be used",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			method := tc.method
			if method == "" {
				method = unaryApiName
			}
			sender := &recordingRelaySender{parser: grpcParserWithAWrite(t), send: answeringWith(tc.result, tc.err)}
			st, trailer := callGRPCListenerMethod(t, sender, method)

			info := requireGRPCRouterReply(t, st, trailer, tc.code, tc.routerError)
			require.Equal(t, tc.message, st.Message())
			want := map[string]string{"guid": trailer.Get(common.GUID_HEADER_NAME)[0]}
			for key, value := range tc.info {
				want[key] = value
			}
			require.Equal(t, want, info, "the detail's metadata: the request id, and a write's outcome and hash")
		})
	}
}

// The listener's refusals made before any relay, and its answer to a handler that stopped, name
// their router error too: a method the spec switches off and a call whose client sends a second
// message are REQUEST_REFUSED with UNIMPLEMENTED, and a handler failure is ROUTER_FAULT with
// INTERNAL. The proxy writes the last two, and its names are the ones chainlib publishes.
func TestGrpcChainListener_TheListenersOwnRefusalsNameTheirRouterError(t *testing.T) {
	var spec spectypes.Spec
	require.NoError(t, json.Unmarshal([]byte(`{
      "index": "SUIT", "name": "gRPC test", "enabled": true, "average_block_time": 1000,
      "api_collections": [{
        "enabled": true,
        "collection_data": {"api_interface": "grpc", "internal_path": "", "type": "", "add_on": ""},
        "apis": [
          {"name": "`+unaryApiName+`", "enabled": true, "compute_units": 10, "category": {"stateful": 0}},
          {"name": "a.Svc/Off", "enabled": false, "compute_units": 10, "category": {}}
        ]
      }]
    }`), &spec))
	parser, err := NewGrpcChainParser()
	require.NoError(t, err)
	parser.SetSpec(spec)
	sender := &recordingRelaySender{parser: parser, send: func(call relayCall) (*common.RelayResult, error) {
		if call.req == "fail" {
			panic("the handler failed")
		}
		return &common.RelayResult{Reply: &pairingtypes.RelayReply{Data: []byte("ok")}, StatusCode: http.StatusOK}, nil
	}}
	conn, err := grpc.NewClient(startTestGrpcListener(t, sender), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	t.Run("a method the spec switches off", func(t *testing.T) {
		var reply []byte
		var trailer metadata.MD
		err := conn.Invoke(ctx, "/a.Svc/Off", []byte("{}"), &reply, grpc.ForceCodec(grpcproxy.RawBytesCodec{}), grpc.WaitForReady(true), grpc.Trailer(&trailer))
		requireGRPCRouterReply(t, status.Convert(err), trailer, codes.Unimplemented, RouterReplyRequestRefused)
		require.Equal(t, switchedOffGRPCMethodMessage, status.Convert(err).Message())
	})
	t.Run("a client that sends a second message", func(t *testing.T) {
		stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true}, "/"+unaryApiName, grpc.ForceCodec(grpcproxy.RawBytesCodec{}))
		require.NoError(t, err)
		require.NoError(t, stream.SendMsg([]byte("one")))
		require.NoError(t, stream.SendMsg([]byte("two")))
		require.NoError(t, stream.CloseSend())
		var reply []byte
		err = stream.RecvMsg(&reply)
		requireGRPCRouterReply(t, status.Convert(err), stream.Trailer(), codes.Unimplemented, RouterReplyRequestRefused)
		require.Equal(t, common.UnservedGRPCCallError.Error(), status.Convert(err).Message())
	})
	t.Run("a handler that stopped", func(t *testing.T) {
		var reply []byte
		var trailer metadata.MD
		err := conn.Invoke(ctx, "/"+unaryApiName, []byte("fail"), &reply, grpc.ForceCodec(grpcproxy.RawBytesCodec{}), grpc.WaitForReady(true), grpc.Trailer(&trailer))
		requireGRPCRouterReply(t, status.Convert(err), trailer, codes.Internal, RouterReplyRouterFault)
		require.Equal(t, grpcproxy.HandlerFailedMessage, status.Convert(err).Message())
	})
}

// A call on a chain spec that serves nothing on gRPC, a spec switched off as a whole ("enabled":
// false) or one whose gRPC collection is switched off, for a method the spec does not list, fails to
// parse before any provider is picked (common.APINotSupportedError: the parser holds no collection
// for it). The router does not serve the method (D13): the listener refuses it as the call gate
// refuses a method the spec switches off, UNIMPLEMENTED, REQUEST_REFUSED, with the gate's sentence,
// in masked builds too, and nothing is sent (MAG-5131). It was INTERNAL, ROUTER_FAULT, "the router
// could not complete the request", and the masked fallback in masked builds.
func TestGrpcChainListener_ACallOnASpecThatServesNothingIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name string
		spec string
	}{
		{
			name: "a spec switched off as a whole",
			spec: `{
      "index": "SUIT", "name": "gRPC test", "enabled": false, "average_block_time": 1000,
      "api_collections": [{
        "enabled": true,
        "collection_data": {"api_interface": "grpc", "internal_path": "", "type": "", "add_on": ""},
        "apis": [{"name": "` + unaryApiName + `", "enabled": true, "compute_units": 10, "category": {"stateful": 0}}]
      }]
    }`,
		},
		{
			name: "a spec whose gRPC collection is switched off, for a method it does not list",
			spec: `{
      "index": "SUIT", "name": "gRPC test", "enabled": true, "average_block_time": 1000,
      "api_collections": [{
        "enabled": false,
        "collection_data": {"api_interface": "grpc", "internal_path": "", "type": "", "add_on": ""},
        "apis": [{"name": "a.Svc/Listed", "enabled": true, "compute_units": 10, "category": {"stateful": 0}}]
      }]
    }`,
		},
	} {
		for _, masked := range []string{"false", "true"} {
			t.Run(fmt.Sprintf("%s, masked %s", tc.name, masked), func(t *testing.T) {
				previous := metrics.ReturnMaskedErrors
				metrics.ReturnMaskedErrors = masked
				t.Cleanup(func() { metrics.ReturnMaskedErrors = previous })

				var spec spectypes.Spec
				require.NoError(t, json.Unmarshal([]byte(tc.spec), &spec))
				parser, err := NewGrpcChainParser()
				require.NoError(t, err)
				parser.SetSpec(spec)
				// The relay sender parses the call before it picks a provider (ParseRelay), and
				// returns the parse error as it came.
				parseErrs := make(chan error, 1)
				var sent atomic.Bool
				sender := &recordingRelaySender{parser: parser, send: func(call relayCall) (*common.RelayResult, error) {
					if _, err := parser.ParseMsg(call.url, []byte(call.req), call.connectionType, call.metadata, extensionslib.ExtensionInfo{}); err != nil {
						parseErrs <- err
						return nil, err
					}
					sent.Store(true)
					return &common.RelayResult{Reply: &pairingtypes.RelayReply{Data: []byte("ok")}, StatusCode: http.StatusOK}, nil
				}}

				st, trailer := callGRPCListenerMethod(t, sender, unaryApiName)
				require.False(t, sent.Load(), "nothing is sent")
				require.Len(t, parseErrs, 1, "the call fails to parse")
				require.ErrorIs(t, <-parseErrs, common.APINotSupportedError, "the parser holds no collection for the call")
				requireGRPCRouterReply(t, st, trailer, codes.Unimplemented, RouterReplyRequestRefused)
				require.Equal(t, switchedOffGRPCMethodMessage, st.Message())
			})
		}
	}
}

// A call whose client sends a second message is refused, REQUEST_REFUSED, after its first message
// was relayed. When that message was a write the relay accepted, the refusal's trailers carry the
// write's outcome and hash, and so does its ErrorInfo detail, as on the router's other replies to a
// call (MAG-5131).
// The write was relayed before the second message was seen, which predates this reply (MAG-5133).
func TestGrpcChainListener_ARefusalAfterARelayedWriteNamesTheWritesOutcome(t *testing.T) {
	sender := &recordingRelaySender{parser: grpcParserWithAWrite(t), send: answeringWith(&common.RelayResult{
		Reply: &pairingtypes.RelayReply{Data: []byte("ok"), Metadata: []pairingtypes.Metadata{
			{Name: common.WRITE_OUTCOME_HEADER_NAME, Value: "accepted"},
			{Name: common.TX_HASH_HEADER_NAME, Value: "C0FFEE"},
		}},
		StatusCode: http.StatusOK,
	}, nil)}
	conn, err := grpc.NewClient(startTestGrpcListener(t, sender), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true}, "/"+grpcWriteApiName, grpc.ForceCodec(grpcproxy.RawBytesCodec{}))
	require.NoError(t, err)
	require.NoError(t, stream.SendMsg([]byte("one")))
	require.NoError(t, stream.SendMsg([]byte("two")))
	require.NoError(t, stream.CloseSend())
	var reply []byte
	err = stream.RecvMsg(&reply)

	trailer := stream.Trailer()
	info := requireGRPCRouterReply(t, status.Convert(err), trailer, codes.Unimplemented, RouterReplyRequestRefused)
	require.Equal(t, common.UnservedGRPCCallError.Error(), status.Convert(err).Message())
	require.Equal(t, []string{"accepted"}, trailer.Get(common.WRITE_OUTCOME_HEADER_NAME))
	require.Equal(t, map[string]string{"guid": trailer.Get(common.GUID_HEADER_NAME)[0], "write_outcome": "accepted", "tx_hash": "C0FFEE"}, info,
		"the detail names the write's outcome and hash the trailers carry")
}

// The router itself failed (common.RouterFault): a read is answered INTERNAL, ROUTER_FAULT. A write
// that ends the same way is never INTERNAL: the router cannot tell whether it ran, so it is
// UNKNOWN, OUTCOME_UNKNOWN, unless the reply says it was not sent, which is UNAVAILABLE. The router
// fault cannot be caused from outside the router, so it is driven here with the error the relay
// returns.
func TestGrpcChainListener_TheRoutersOwnFailureIsInternal(t *testing.T) {
	fault := testRouterFault{errors.New("RelayPrivateData is nil")}
	for _, tc := range []struct {
		name        string
		method      string
		result      *common.RelayResult
		code        codes.Code
		routerError RouterReplyCode
	}{
		{"a read", unaryApiName, nil, codes.Internal, RouterReplyRouterFault},
		{"a write that may have run", grpcWriteApiName, nil, codes.Unknown, RouterReplyOutcomeUnknown},
		{"a write that was not sent", grpcWriteApiName, replyHeaders(common.WRITE_OUTCOME_HEADER_NAME, "not_sent"), codes.Unavailable, RouterReplyNoProviderAnswer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sender := &recordingRelaySender{parser: grpcParserWithAWrite(t), send: answeringWith(tc.result, fault)}
			st, trailer := callGRPCListenerMethod(t, sender, tc.method)
			requireGRPCRouterReply(t, st, trailer, tc.code, tc.routerError)
			require.Equal(t, grpcRelayFailedMessage, st.Message(), "the router's sentence, never the fault's text")
		})
	}
}

// A write the router answers itself is UNAVAILABLE only when its reply says it was not sent
// (Router-Write-Outcome: not_sent), with the router error a request that was not served gets
// (NotServedRouterReplyCode), NO_PROVIDER_ANSWER when that names none. Without that proof it may
// have run: UNKNOWN, OUTCOME_UNKNOWN, whatever the relay ended on, never a status a client sends
// again. The same failure on a read is UNAVAILABLE, or INTERNAL, ROUTER_FAULT, when no rule reads it
// and no provider was asked.
func TestGrpcChainListener_AWriteIsUnavailableOnlyWhenItWasNotSent(t *testing.T) {
	pinUnavailable := common.WithRouterSentence("Selected provider not available", routersession.SelectedProviderUnavailableError)
	pinBlocked := common.WithRouterSentence("Selected provider cannot be retried", routersession.SelectedProviderAlreadyFailedError)
	noProviders := utils.FormatErrorSilent("failed relay", routersession.PairingListEmptyError)
	unread := errors.New("write: broken pipe")
	for _, tc := range []struct {
		name        string
		method      string
		result      *common.RelayResult
		err         error
		code        codes.Code
		routerError RouterReplyCode
	}{
		{"a pinned write that was not sent", grpcWriteApiName, replyHeaders(common.WRITE_OUTCOME_HEADER_NAME, "not_sent"), pinUnavailable, codes.Unavailable, RouterReplyProviderUnavailable},
		{"a write pinned to a provider it blocks, not sent", grpcWriteApiName, replyHeaders(common.WRITE_OUTCOME_HEADER_NAME, "not_sent"), pinBlocked, codes.Unavailable, RouterReplyProviderUnavailable},
		{"a write no provider could take, not sent", grpcWriteApiName, replyHeaders(common.WRITE_OUTCOME_HEADER_NAME, "not_sent"), noProviders, codes.Unavailable, RouterReplyNoProviders},
		{"a write the router cannot read, not sent", grpcWriteApiName, replyHeaders(common.WRITE_OUTCOME_HEADER_NAME, "not_sent"), unread, codes.Unavailable, RouterReplyNoProviderAnswer},
		{"a pinned write with no proof it was not sent", grpcWriteApiName, nil, pinUnavailable, codes.Unknown, RouterReplyOutcomeUnknown},
		{"a write the router cannot read, with no proof", grpcWriteApiName, replyHeaders(common.PROVIDER_ADDRESS_HEADER_NAME, "node-a"), unread, codes.Unknown, RouterReplyOutcomeUnknown},
		{"a pinned read", unaryApiName, nil, pinUnavailable, codes.Unavailable, RouterReplyProviderUnavailable},
		{"a read pinned to a provider it blocks", unaryApiName, nil, pinBlocked, codes.Unavailable, RouterReplyProviderUnavailable},
		{"a read no provider could take", unaryApiName, nil, noProviders, codes.Unavailable, RouterReplyNoProviders},
		{"a read the router cannot read, no provider asked", unaryApiName, nil, unread, codes.Internal, RouterReplyRouterFault},
		{"a read the router cannot read, a provider asked", unaryApiName, replyHeaders(common.PROVIDER_ADDRESS_HEADER_NAME, "node-a"), unread, codes.Unavailable, RouterReplyNoProviderAnswer},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sender := &recordingRelaySender{parser: grpcParserWithAWrite(t), send: answeringWith(tc.result, tc.err)}
			st, trailer := callGRPCListenerMethod(t, sender, tc.method)
			requireGRPCRouterReply(t, st, trailer, tc.code, tc.routerError)
		})
	}
}

// Ticket tests 11 and 12, at the listener: a node's own status is passed on as it came, with no
// router error, while the router's reply with the same status carries one. A node that answered
// DEADLINE_EXCEEDED and a relay none of whose providers answered in time both end
// DEADLINE_EXCEEDED; only the second names NO_PROVIDER_ANSWER. The same holds for UNAVAILABLE.
func TestGrpcChainListener_OnlyTheRoutersReplyNamesARouterError(t *testing.T) {
	for _, code := range []codes.Code{codes.DeadlineExceeded, codes.Unavailable} {
		t.Run(code.String(), func(t *testing.T) {
			nodeError, err := json.Marshal(GrpcNodeErrorResponse{ErrorMessage: "the node's own words", ErrorCode: uint32(code)})
			require.NoError(t, err)
			node := &recordingRelaySender{parser: grpcParserWithAWrite(t), send: answeringWith(
				&common.RelayResult{Reply: &pairingtypes.RelayReply{Data: nodeError}, StatusCode: int(code), IsNodeError: true}, nil)}
			nodeStatus, nodeTrailer := callGRPCListenerMethod(t, node, unaryApiName)
			require.Equal(t, code, nodeStatus.Code())
			require.Equal(t, "the node's own words", nodeStatus.Message())
			requireNoGRPCRouterError(t, nodeStatus, nodeTrailer)

			noAnswer := &common.ClientFacingError{RouterErrorCode: common.RouterErrorConnectionRefused.Code}
			if code == codes.DeadlineExceeded {
				noAnswer = &common.ClientFacingError{TimedOut: true, RouterErrorCode: common.RouterErrorContextDeadline.Code}
			}
			router := &recordingRelaySender{parser: grpcParserWithAWrite(t), send: answeringWith(&common.RelayResult{ClientFacing: noAnswer}, errors.New("failed relay"))}
			routerStatus, routerTrailer := callGRPCListenerMethod(t, router, unaryApiName)
			requireGRPCRouterReply(t, routerStatus, routerTrailer, code, RouterReplyNoProviderAnswer)
		})
	}
}

// NotServedRouterReplyCode is the one reading of a request no provider served, for JSON-RPC's write
// reply and the gRPC listener alike.
func TestNotServedRouterReplyCode(t *testing.T) {
	pin := common.WithRouterSentence("Selected provider not available", routersession.SelectedProviderUnavailableError)
	pinFailed := common.WithRouterSentence("Selected provider cannot be retried", routersession.SelectedProviderAlreadyFailedError)
	empty := utils.FormatErrorSilent("failed relay", routersession.PairingListEmptyError)
	disabled := fmt.Errorf("pairing: %w", routersession.AllProviderEndpointsDisabledError)
	behind := common.WithRouterSentence("all endpoints failed consistency pre-validation",
		fmt.Errorf("all endpoints failed consistency pre-validation: %w", routersession.ConsistencyPreValidationError))
	notBuilt := fmt.Errorf("%w: %w", common.GRPCRequestNotSentError, errors.New("reflection timed out"))
	for i, tc := range []struct {
		cause       error
		nothingSent bool
		want        RouterReplyCode
	}{
		{pin, true, RouterReplyProviderUnavailable},
		{pin, false, RouterReplyProviderUnavailable},
		{pinFailed, true, RouterReplyProviderUnavailable},
		{pinFailed, false, RouterReplyProviderUnavailable},
		{empty, true, RouterReplyNoProviders},
		{empty, false, RouterReplyNoProviderAnswer},
		{disabled, true, RouterReplyNoProviders},
		{disabled, false, RouterReplyNoProviderAnswer},
		{behind, true, RouterReplyNoProviders},
		{behind, false, RouterReplyNoProviderAnswer},
		{notBuilt, true, RouterReplyNoProviders},
		{notBuilt, false, RouterReplyNoProviders},
		{errors.New("anything else"), true, RouterReplyNoProviderAnswer},
		{nil, true, RouterReplyNoProviderAnswer},
	} {
		require.Equal(t, tc.want, NotServedRouterReplyCode(tc.cause, tc.nothingSent), "tc #%d", i)
	}
}
