package routersession

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const detailsTestKey = "mag5129-unit-key-9d2e41"

func init() { utils.RegisterSecrets(detailsTestKey) }

func mustAny(t *testing.T, m proto.Message) *anypb.Any {
	t.Helper()
	detail, err := anypb.New(m)
	require.NoError(t, err)
	return detail
}

// A detail that holds no secret comes back as the very value the node sent: not decoded and
// encoded again, so nothing about its bytes can change.
func TestRedactStatusDetails_CleanDetailsComeBackAsSent(t *testing.T) {
	info := mustAny(t, &errdetails.ErrorInfo{Reason: "ABOVE_LATEST_AVAILABLE", Domain: "node.example", Metadata: map[string]string{"latest": "100"}})
	retry := mustAny(t, &errdetails.RetryInfo{})
	got := redactStatusDetails(codes.InvalidArgument, []*anypb.Any{info, retry})
	require.Len(t, got, 2)
	require.Same(t, info, got[0])
	require.Same(t, retry, got[1])
}

// The key is masked in every string field of a known detail, nested and repeated ones and map
// values included, and every other field keeps its value.
func TestRedactStatusDetails_MasksTheKeyInEveryStringField(t *testing.T) {
	badRequest := &errdetails.BadRequest{FieldViolations: []*errdetails.BadRequest_FieldViolation{
		{Field: "auth", Description: "key " + detailsTestKey + " unknown"},
		{Field: "digest", Description: "missing"},
	}}
	info := &errdetails.ErrorInfo{Reason: "API_KEY_INVALID", Domain: "node.example", Metadata: map[string]string{"key": detailsTestKey, "plan": "free"}}
	sent := []*anypb.Any{mustAny(t, badRequest), mustAny(t, info)}

	got := redactStatusDetails(codes.InvalidArgument, sent)

	require.Len(t, got, 2)
	require.Equal(t, sent[0].GetTypeUrl(), got[0].GetTypeUrl())
	var gotBadRequest errdetails.BadRequest
	require.NoError(t, got[0].UnmarshalTo(&gotBadRequest))
	require.Equal(t, "key "+utils.RedactedMark+" unknown", gotBadRequest.GetFieldViolations()[0].GetDescription())
	require.Equal(t, "auth", gotBadRequest.GetFieldViolations()[0].GetField())
	require.Equal(t, "missing", gotBadRequest.GetFieldViolations()[1].GetDescription())
	var gotInfo errdetails.ErrorInfo
	require.NoError(t, got[1].UnmarshalTo(&gotInfo))
	require.Equal(t, "API_KEY_INVALID", gotInfo.GetReason())
	require.Equal(t, map[string]string{"key": utils.RedactedMark, "plan": "free"}, gotInfo.GetMetadata())
}

// A detail nesting an Any is masked around it, and a nested Any with nothing to mask is left whole:
// its type url reads as a url ("type.googleapis.com/google.rpc.ErrorInfo"), and masking would cut it.
func TestRedactStatusDetails_LeavesANestedAnyWhole(t *testing.T) {
	nested := mustAny(t, &errdetails.ErrorInfo{Reason: "INNER"})
	sent := mustAny(t, &spb.Status{Message: "outer " + detailsTestKey, Details: []*anypb.Any{nested}})

	got := redactStatusDetails(codes.InvalidArgument, []*anypb.Any{sent})

	require.Len(t, got, 1)
	var outer spb.Status
	require.NoError(t, got[0].UnmarshalTo(&outer))
	require.Equal(t, "outer "+utils.RedactedMark, outer.GetMessage())
	require.Len(t, outer.GetDetails(), 1)
	require.True(t, proto.Equal(nested, outer.GetDetails()[0]))
}

// holdsTheKey reports whether the key is anywhere in the details as the client receives them.
func holdsTheKey(t *testing.T, details []*anypb.Any) bool {
	t.Helper()
	for _, detail := range details {
		encoded, err := proto.Marshal(detail)
		require.NoError(t, err)
		if bytes.Contains(encoded, []byte(detailsTestKey)) {
			return true
		}
	}
	return false
}

// A detail that wraps others, as a google.rpc.Status does, has the key masked in the details it
// wraps too, each packed again under its own type url, with every other field as sent.
func TestRedactStatusDetails_MasksTheDetailsADetailWraps(t *testing.T) {
	inner := mustAny(t, &errdetails.ErrorInfo{Reason: "UPSTREAM", Metadata: map[string]string{"url": "https://node.example/v2/" + detailsTestKey}})
	clean := mustAny(t, &errdetails.ErrorInfo{Reason: "CLEAN"})
	sent := mustAny(t, &spb.Status{Message: "wrapped", Details: []*anypb.Any{inner, clean}})

	got := redactStatusDetails(codes.InvalidArgument, []*anypb.Any{sent})

	require.Len(t, got, 1)
	require.False(t, holdsTheKey(t, got))
	var outer spb.Status
	require.NoError(t, got[0].UnmarshalTo(&outer))
	require.Equal(t, "wrapped", outer.GetMessage())
	require.Len(t, outer.GetDetails(), 2)
	require.Equal(t, inner.GetTypeUrl(), outer.GetDetails()[0].GetTypeUrl())
	var gotInner errdetails.ErrorInfo
	require.NoError(t, outer.GetDetails()[0].UnmarshalTo(&gotInner))
	require.Equal(t, "UPSTREAM", gotInner.GetReason())
	require.Equal(t, map[string]string{"url": "https://node.example/v2/" + utils.RedactedMark}, gotInner.GetMetadata())
	require.True(t, proto.Equal(clean, outer.GetDetails()[1]), "a wrapped detail with nothing to mask is kept as sent")
}

// A detail whose type is google.protobuf.Any itself is read through: what it carries is masked,
// and the type url it carries stays as sent. With nothing to mask, the detail comes back as sent.
func TestRedactStatusDetails_ReadsThroughADetailOfTypeAny(t *testing.T) {
	carriesKey := mustAny(t, mustAny(t, &errdetails.DebugInfo{Detail: "GET https://node.example/v2/" + detailsTestKey}))
	clean := mustAny(t, mustAny(t, &errdetails.ErrorInfo{Reason: "CLEAN"}))

	got := redactStatusDetails(codes.InvalidArgument, []*anypb.Any{carriesKey, clean})

	require.Len(t, got, 2)
	require.False(t, holdsTheKey(t, got))
	var carried anypb.Any
	require.NoError(t, got[0].UnmarshalTo(&carried))
	require.Equal(t, "type.googleapis.com/google.rpc.DebugInfo", carried.GetTypeUrl())
	var debug errdetails.DebugInfo
	require.NoError(t, carried.UnmarshalTo(&debug))
	require.Equal(t, "GET https://node.example/v2/"+utils.RedactedMark, debug.GetDetail())
	require.Same(t, clean, got[1])
}

// A map key is the node's to choose, as a value is, so the key is masked in either.
func TestRedactStatusDetails_MasksMapKeys(t *testing.T) {
	sent := mustAny(t, &errdetails.ErrorInfo{Reason: "API_KEY_INVALID", Metadata: map[string]string{detailsTestKey: "unknown", "plan": "free"}})

	got := redactStatusDetails(codes.InvalidArgument, []*anypb.Any{sent})

	require.Len(t, got, 1)
	var info errdetails.ErrorInfo
	require.NoError(t, got[0].UnmarshalTo(&info))
	require.Equal(t, map[string]string{utils.RedactedMark: "unknown", "plan": "free"}, info.GetMetadata())
}

// Bytes are not text, and a field the router's copy of the type does not know is only bytes to it:
// neither can have the key masked in place, so a detail holding the key there is left off. Without
// it the detail comes back as sent.
func TestRedactStatusDetails_LeavesOffWhatItCannotMask(t *testing.T) {
	unknownField := func(text string) *anypb.Any {
		info := &errdetails.ErrorInfo{Reason: "NEWER_NODE"}
		raw := protowire.AppendTag(nil, 99, protowire.BytesType)
		info.ProtoReflect().SetUnknown(protowire.AppendString(raw, text))
		return mustAny(t, info)
	}
	cleanBytes := mustAny(t, wrapperspb.Bytes([]byte{0x01, 0x02, 0x03}))
	cleanUnknown := unknownField("checkpoint 9")
	sent := []*anypb.Any{
		mustAny(t, wrapperspb.Bytes([]byte("called https://node.example/v2/"+detailsTestKey))),
		cleanBytes,
		unknownField("https://node.example/v2/" + detailsTestKey),
		cleanUnknown,
	}

	got := redactStatusDetails(codes.InvalidArgument, sent)

	require.Len(t, got, 2)
	require.Same(t, cleanBytes, got[0])
	require.Same(t, cleanUnknown, got[1])
}

// Each nested Any is decoded on its own, so how deep the masking reads is bounded: a detail nested
// deeper than maxNestedAnyDepth is left off, not read without a bound.
func TestRedactStatusDetails_ReadsNestedAnysToABound(t *testing.T) {
	nest := func(levels int) *anypb.Any {
		detail := mustAny(t, &errdetails.ErrorInfo{Reason: "DEEP"})
		for i := 0; i < levels; i++ {
			detail = mustAny(t, detail)
		}
		return detail
	}
	withinBound, beyondBound := nest(maxNestedAnyDepth), nest(maxNestedAnyDepth+1)

	got := redactStatusDetails(codes.InvalidArgument, []*anypb.Any{withinBound, beyondBound})

	require.Len(t, got, 1)
	require.Same(t, withinBound, got[0])
}

// A detail of a type the router does not know is kept as sent when its bytes hold nothing the
// masking withholds, and left off when they do: its text cannot be told from the rest of it.
func TestRedactStatusDetails_UnknownTypeKeptOnlyWithoutASecret(t *testing.T) {
	clean := &anypb.Any{TypeUrl: "type.googleapis.com/vendor.v1.Opaque", Value: []byte{0x0a, 0x03, 'a', 'b', 'c'}}
	withKey := &anypb.Any{TypeUrl: "type.googleapis.com/vendor.v1.Opaque", Value: append([]byte{0x0a, byte(len(detailsTestKey))}, detailsTestKey...)}

	got := redactStatusDetails(codes.InvalidArgument, []*anypb.Any{clean, withKey})

	require.Len(t, got, 1)
	require.Same(t, clean, got[0])
}

// Text that only reads like a url is not a credential: a gRPC method name in a detail and the type
// url inside a vendor detail that wraps a standard one come back as sent (MAG-5129). utils.RedactSecrets
// cut the first to ".../[redacted]" and left the second off, since its bytes read as a url.
func TestRedactStatusDetails_KeepsMethodNamesAndTypeURLs(t *testing.T) {
	withMethod := mustAny(t, &errdetails.ErrorInfo{Reason: "ABOVE_LATEST_AVAILABLE", Domain: "sui.io", Metadata: map[string]string{"method": "sui.rpc.v2.LedgerService/GetCheckpoint"}})
	wrapped := mustAny(t, &errdetails.ErrorInfo{Reason: "UPSTREAM"})
	wrappedBytes, err := proto.Marshal(wrapped)
	require.NoError(t, err)
	vendor := &anypb.Any{TypeUrl: "type.googleapis.com/vendor.v1.Wrapped", Value: protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), wrappedBytes)}
	help := mustAny(t, &errdetails.Help{Links: []*errdetails.Help_Link{{Description: "errors", Url: "https://docs.sui.io/guides/errors#above-latest"}}})

	got := redactStatusDetails(codes.InvalidArgument, []*anypb.Any{withMethod, vendor, help})

	require.Len(t, got, 3, "every detail is kept")
	require.Same(t, withMethod, got[0], "a method name is not a credential")
	require.Same(t, vendor, got[1], "nor is a type url in a detail of a type the router does not know")
	require.Same(t, help, got[2], "nor a help link with none in it")
}

// A details-bearing reply survives the JSON it crosses the relay in, and the listener rebuilds
// the node's status from it whole. Details that do not read back cost the details only.
func TestGRPCNodeErrorResponse_StatusRebuildsTheNodesStatus(t *testing.T) {
	sent, err := status.New(codes.OutOfRange, "checkpoint 9 is above the latest").WithDetails(
		&errdetails.ErrorInfo{Reason: "AboveLatestAvailable", Domain: "node.example"})
	require.NoError(t, err)
	body, err := json.Marshal(GRPCNodeErrorResponse{
		ErrorMessage: sent.Message(),
		ErrorCode:    uint32(sent.Code()),
		ErrorDetails: marshalStatusDetails(sent.Proto().GetDetails()),
	})
	require.NoError(t, err)

	var carried GRPCNodeErrorResponse
	require.NoError(t, json.Unmarshal(body, &carried))
	require.True(t, proto.Equal(sent.Proto(), carried.Status().Proto()))

	carried.ErrorDetails = []byte{0xff, 0xff}
	rebuilt := carried.Status()
	require.Equal(t, codes.OutOfRange, rebuilt.Code())
	require.Equal(t, sent.Message(), rebuilt.Message())
	require.Empty(t, rebuilt.Proto().GetDetails())
}

// handleGRPCError carries the node's details, masked, in the reply body, and returns the node's
// trailers beside its headers, without the raw grpc-status-details-bin: an unmasked copy of the
// details must not travel next to the masked one, whatever a spec lists.
func TestHandleGRPCError_KeepsDetailsAndTrailers(t *testing.T) {
	sent, err := status.New(codes.InvalidArgument, "bad field").WithDetails(
		&errdetails.BadRequest{FieldViolations: []*errdetails.BadRequest_FieldViolation{{Field: "auth", Description: detailsTestKey}}})
	require.NoError(t, err)
	header := metadata.Pairs("x-node-height", "1")
	trailer := metadata.Pairs("x-node-checkpoint", "2", grpcStatusDetailsTrailer, "raw-details-bytes")

	resp, callErr := (&GRPCDirectRPCConnection{}).handleGRPCError(context.Background(), sent.Err(), header, trailer, grpcCallAnswered)

	require.Error(t, callErr)
	require.NotNil(t, resp)
	require.Equal(t, []string{"1"}, resp.Metadata["x-node-height"])
	require.Equal(t, []string{"2"}, resp.Trailers["x-node-checkpoint"])
	require.NotContains(t, resp.Trailers, grpcStatusDetailsTrailer)
	require.Contains(t, trailer, grpcStatusDetailsTrailer, "the node's own metadata is not changed")

	var body GRPCNodeErrorResponse
	require.NoError(t, json.Unmarshal(resp.Data, &body))
	got := body.Status()
	require.Equal(t, codes.InvalidArgument, got.Code())
	require.Equal(t, "bad field", got.Message())
	details := got.Details()
	require.Len(t, details, 1)
	badRequest, ok := details[0].(*errdetails.BadRequest)
	require.True(t, ok, "detail is %T", details[0])
	require.Equal(t, "auth", badRequest.GetFieldViolations()[0].GetField())
	require.Equal(t, utils.RedactedMark, badRequest.GetFieldViolations()[0].GetDescription())
}

// handleGRPCError masks the node's message as the node wrote it, before it builds the reply: the
// message in the reply is the one a stream's ending status carries (ClientStatus), with a url's
// query and the router's key withheld and any other text as the node wrote it. The error it returns
// keeps the node's text as sent, for the classifier and the log.
func TestHandleGRPCError_MasksTheMessageAsTheNodeWroteIt(t *testing.T) {
	cases := []struct {
		name    string
		message string
		absent  []string // text the reply's message must not hold
		asSent  bool     // the reply's message is the node's, character for character
	}{
		{
			name:    "a url with a query",
			message: "plan usage is over its limit, see https://usage.node.example/v1/plan?project=7&view=daily",
			absent:  []string{"project=7", "view=daily"},
		},
		{name: "the router's key", message: "key " + detailsTestKey + " is not allowed", absent: []string{detailsTestKey}},
		{name: "text with markup characters", message: "invalid transaction: signature <0> & <1> do not match", asSent: true},
		{name: "text in another script", message: "معاملة غير صالحة: 签名无效", asSent: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sent := status.New(codes.ResourceExhausted, tc.message)

			resp, callErr := (&GRPCDirectRPCConnection{}).handleGRPCError(context.Background(), sent.Err(), nil, nil, grpcCallAnswered)

			require.NotNil(t, resp)
			var body GRPCNodeErrorResponse
			require.NoError(t, json.Unmarshal(resp.Data, &body))
			for _, withheld := range tc.absent {
				require.NotContains(t, body.ErrorMessage, withheld)
			}
			if tc.asSent {
				require.Equal(t, tc.message, body.ErrorMessage, "a message with nothing to withhold is the node's")
			}
			require.Equal(t, ClientStatus(sent).Message(), body.ErrorMessage, "the unary reply and the stream's status carry one message")
			var statusErr *GRPCStatusError
			require.ErrorAs(t, callErr, &statusErr)
			require.Equal(t, tc.message, statusErr.Message, "the returned error keeps the node's text")
		})
	}
}

// ClientStatus, the status a client's stream ends with when the node refuses the request, keeps the
// node's code and masks the router's key in the message as well as in the details, as a unary node
// error's are masked.
func TestClientStatus_MasksTheKeyInTheMessageAndTheDetails(t *testing.T) {
	sent, err := status.New(codes.InvalidArgument, "key "+detailsTestKey+" is not valid for this stream").WithDetails(
		&errdetails.ErrorInfo{Reason: "API_KEY_INVALID", Domain: "node.example", Metadata: map[string]string{"key": detailsTestKey}})
	require.NoError(t, err)

	got := ClientStatus(sent)

	require.Equal(t, codes.InvalidArgument, got.Code())
	require.NotContains(t, got.Message(), detailsTestKey, "the message is masked")
	require.Contains(t, got.Message(), "is not valid for this stream", "and keeps the rest of its text")
	require.Len(t, got.Details(), 1)
	info, isInfo := got.Details()[0].(*errdetails.ErrorInfo)
	require.True(t, isInfo)
	require.Equal(t, "API_KEY_INVALID", info.GetReason())
	require.Equal(t, utils.RedactedMark, info.GetMetadata()["key"], "the details are masked")
}

// accountDetails are the details a quota or credential refusal from a Google-style API carries: the
// account they name (a project number, an account email) beside what the client needs to read the
// refusal.
func accountDetails(t *testing.T) []*anypb.Any {
	t.Helper()
	return []*anypb.Any{
		mustAny(t, &errdetails.ErrorInfo{Reason: "RATE_LIMIT_EXCEEDED", Domain: "googleapis.com", Metadata: map[string]string{
			"consumer":      "projects/123456789",
			"containerInfo": "123456789",
			"activationUrl": "https://console.developers.google.com/apis/api/node.googleapis.com/overview?project=123456789",
			"quota_metric":  "node.googleapis.com/requests",
			"quota_limit":   "RequestsPerMinutePerProject",
			"service":       "node.googleapis.com",
		}}),
		mustAny(t, &errdetails.QuotaFailure{Violations: []*errdetails.QuotaFailure_Violation{
			{Subject: "project:123456789", Description: "Requests per minute"},
			{Subject: "plan", Description: "per-second limit"},
		}}),
		mustAny(t, &errdetails.ResourceInfo{ResourceType: "service", ResourceName: "node.googleapis.com", Owner: "user:ops@example.com", Description: "enabled by ops@example.com"}),
		mustAny(t, &errdetails.Help{Links: []*errdetails.Help_Link{{Description: "quotas", Url: "https://console.cloud.google.com/iam-admin/quotas?project=123456789&service=node"}}}),
		mustAny(t, &errdetails.RetryInfo{}),
	}
}

// namesTheAccount reports whether the project number or the account email is anywhere in details as
// the client receives them.
func namesTheAccount(t *testing.T, details []*anypb.Any) bool {
	t.Helper()
	for _, detail := range details {
		encoded, err := proto.Marshal(detail)
		require.NoError(t, err)
		if bytes.Contains(encoded, []byte("123456789")) || bytes.Contains(encoded, []byte("ops@example.com")) {
			return true
		}
	}
	return false
}

// A status about the router's own account, PERMISSION_DENIED, UNAUTHENTICATED or RESOURCE_EXHAUSTED,
// has the account its details name masked as a credential is: the project number and the account
// email, wherever a detail holds them. Every other field reaches the client as the node sent it, and
// a detail that names no account comes back byte for byte (MAG-5134).
func TestRedactStatusDetails_MasksTheAccountOnAStatusAboutTheRoutersAccount(t *testing.T) {
	require.True(t, namesTheAccount(t, accountDetails(t)), "premise: the details name the account")
	for _, code := range []codes.Code{codes.PermissionDenied, codes.Unauthenticated, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			sent := accountDetails(t)
			got := redactStatusDetails(code, sent)

			require.Len(t, got, len(sent), "every detail is kept")
			require.False(t, namesTheAccount(t, got))

			var info errdetails.ErrorInfo
			require.NoError(t, got[0].UnmarshalTo(&info))
			require.Equal(t, "RATE_LIMIT_EXCEEDED", info.GetReason())
			require.Equal(t, "googleapis.com", info.GetDomain())
			require.Equal(t, map[string]string{
				"consumer":      utils.RedactedMark,
				"containerInfo": utils.RedactedMark,
				"activationUrl": "https://console.developers.google.com/apis/api/node.googleapis.com/overview?project=" + utils.RedactedMark,
				"quota_metric":  "node.googleapis.com/requests",
				"quota_limit":   "RequestsPerMinutePerProject",
				"service":       "node.googleapis.com",
			}, info.GetMetadata())

			var quota errdetails.QuotaFailure
			require.NoError(t, got[1].UnmarshalTo(&quota))
			require.Equal(t, "project:"+utils.RedactedMark, quota.GetViolations()[0].GetSubject())
			require.Equal(t, "Requests per minute", quota.GetViolations()[0].GetDescription())
			require.Equal(t, "plan", quota.GetViolations()[1].GetSubject(), "a subject that names no account is kept")

			var resource errdetails.ResourceInfo
			require.NoError(t, got[2].UnmarshalTo(&resource))
			require.Equal(t, "service", resource.GetResourceType())
			require.Equal(t, "node.googleapis.com", resource.GetResourceName())
			require.Equal(t, "user:"+utils.RedactedMark, resource.GetOwner())
			require.Equal(t, "enabled by "+utils.RedactedMark, resource.GetDescription())

			var help errdetails.Help
			require.NoError(t, got[3].UnmarshalTo(&help))
			require.Equal(t, "quotas", help.GetLinks()[0].GetDescription())
			require.Equal(t, "https://console.cloud.google.com/iam-admin/quotas?project="+utils.RedactedMark+"&service=node", help.GetLinks()[0].GetUrl())

			require.Same(t, sent[4], got[4], "a detail that names no account comes back as sent")
		})
	}
}

// Any other status is about the request or the node, not the router's account: the account its
// details name passes as the node sent it. Credentials are masked as on every status, and a detail
// that holds none comes back byte for byte.
func TestRedactStatusDetails_PassesTheAccountOnAnyOtherStatus(t *testing.T) {
	for _, code := range []codes.Code{codes.InvalidArgument, codes.FailedPrecondition, codes.NotFound, codes.Unavailable, codes.Internal} {
		sent := accountDetails(t)
		got := redactStatusDetails(code, sent)
		require.Len(t, got, len(sent), code.String())

		var info errdetails.ErrorInfo
		require.NoError(t, got[0].UnmarshalTo(&info))
		require.Equal(t, "projects/123456789", info.GetMetadata()["consumer"], code.String())
		require.Equal(t, "123456789", info.GetMetadata()["containerInfo"], code.String())
		require.Same(t, sent[1], got[1], "%s: the quota violation's subject is kept", code)
		require.Same(t, sent[2], got[2], "%s: the resource's owner and the email are kept", code)
		require.Same(t, sent[4], got[4], code.String())
	}
}

// A detail the router cannot read is kept only when its bytes hold nothing to mask: on a status about
// the router's account, one whose bytes name the account is left off, as one holding a credential is.
func TestRedactStatusDetails_LeavesOffAnUnreadableDetailNamingTheAccount(t *testing.T) {
	naming := &anypb.Any{TypeUrl: "type.googleapis.com/vendor.v1.Opaque", Value: append([]byte{0x0a, 18}, "projects/123456789"...)}
	clean := &anypb.Any{TypeUrl: "type.googleapis.com/vendor.v1.Opaque", Value: []byte{0x0a, 0x03, 'a', 'b', 'c'}}

	got := redactStatusDetails(codes.ResourceExhausted, []*anypb.Any{naming, clean})
	require.Len(t, got, 1)
	require.Same(t, clean, got[0])

	got = redactStatusDetails(codes.InvalidArgument, []*anypb.Any{naming, clean})
	require.Len(t, got, 2, "on any other status it is kept")
}

// The byte before a string in a detail's encoding is its length, which can be a letter or a digit ('4'
// for 52 bytes, 'd' for 100): an unreadable detail that names the account is left off whatever that
// byte is, on a status about the router's account, and kept on any other.
func TestRedactStatusDetails_LeavesOffAnUnreadableDetailNamingTheAccountAtAnyLength(t *testing.T) {
	for _, name := range []string{
		"projects/123456789", "project:my-app-42", "project_number:123456789", "ops@example.com",
		"project 123456789012", `"project_id": "my-app-42"`,
	} {
		for _, length := range []int{30, 40, 48, 52, 65, 70, 95, 97, 100, 122} {
			text := name + " " + strings.Repeat("x", length-len(name)-1)
			value := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), text)
			opaque := &anypb.Any{TypeUrl: "type.googleapis.com/vendor.v1.Opaque", Value: value}

			require.Empty(t, redactStatusDetails(codes.ResourceExhausted, []*anypb.Any{opaque}), "%q in a %d-byte string", name, length)
			require.Len(t, redactStatusDetails(codes.InvalidArgument, []*anypb.Any{opaque}), 1, "%q in a %d-byte string, on another status", name, length)
		}
	}
}

// The unary reply (handleGRPCError) and a stream's ending status (ClientStatus) mask the account the
// same way, and leave the node's code and message as sent.
func TestNodeStatusAboutTheRoutersAccount_IsMaskedOnEveryPath(t *testing.T) {
	sent, err := status.New(codes.ResourceExhausted, "Quota exceeded for quota metric 'Requests'").WithDetails(
		&errdetails.ErrorInfo{Reason: "RATE_LIMIT_EXCEEDED", Domain: "googleapis.com", Metadata: map[string]string{"consumer": "projects/123456789", "service": "node.googleapis.com"}})
	require.NoError(t, err)
	readInfo := func(st *status.Status) *errdetails.ErrorInfo {
		require.Equal(t, codes.ResourceExhausted, st.Code())
		require.Equal(t, "Quota exceeded for quota metric 'Requests'", st.Message())
		require.Len(t, st.Details(), 1)
		info, isInfo := st.Details()[0].(*errdetails.ErrorInfo)
		require.True(t, isInfo)
		return info
	}

	resp, callErr := (&GRPCDirectRPCConnection{}).handleGRPCError(context.Background(), sent.Err(), nil, nil, grpcCallAnswered)
	require.Error(t, callErr)
	var body GRPCNodeErrorResponse
	require.NoError(t, json.Unmarshal(resp.Data, &body))
	unary := readInfo(body.Status())
	require.Equal(t, map[string]string{"consumer": utils.RedactedMark, "service": "node.googleapis.com"}, unary.GetMetadata())

	stream := readInfo(ClientStatus(sent))
	require.Equal(t, map[string]string{"consumer": utils.RedactedMark, "service": "node.googleapis.com"}, stream.GetMetadata())
}

// maskAccountText masks an account's id where text names it, and leaves text that names none, a
// method name or a type url among it, as written.
func TestMaskAccountText(t *testing.T) {
	for text, want := range map[string]string{
		"projects/123456789":                         "projects/" + utils.RedactedMark,
		"project:my-app-42":                          "project:" + utils.RedactedMark,
		"consumer 'project_number:123456789'":        "consumer 'project_number:" + utils.RedactedMark + "'",
		"https://x.example/v1?project=123&region=eu": "https://x.example/v1?project=" + utils.RedactedMark + "&region=eu",
		"billingAccounts/0X0X0X-0X0X0X":              "billingAccounts/" + utils.RedactedMark,
		"contact ops@example.com now":                "contact " + utils.RedactedMark + " now",
		"sui.rpc.v2.LedgerService/GetCheckpoint":     "sui.rpc.v2.LedgerService/GetCheckpoint",
		"type.googleapis.com/google.rpc.ErrorInfo":   "type.googleapis.com/google.rpc.ErrorInfo",
		"Requests per minute":                        "Requests per minute",
		"projects/" + utils.RedactedMark:             "projects/" + utils.RedactedMark,

		// A project in prose, a JSON text's quoted keys, and a key with a prefix or spaces.
		"used in project 123456789012 before":                                       "used in project " + utils.RedactedMark + " before",
		"Project number 123456789012 has no quota left":                             "Project number " + utils.RedactedMark + " has no quota left",
		"Project ID my-app-42 is over quota":                                        "Project ID " + utils.RedactedMark + " is over quota",
		`{"project_number":"123456789","consumer_id": "cons-889911","plan":"free"}`: `{"project_number":"` + utils.RedactedMark + `","consumer_id": "` + utils.RedactedMark + `","plan":"free"}`,
		`{"consumer": "projects/123456789"}`:                                        `{"consumer": "` + utils.RedactedMark + `"}`,
		"quota_project_id: my-app-42; gcp_project=my-app-42":                        "quota_project_id: " + utils.RedactedMark + "; gcp_project=" + utils.RedactedMark,
		"accountId=acct-77123":                                                      "accountId=" + utils.RedactedMark,
		"https://x.example/v1/projects/123456789/zones/a":                           "https://x.example/v1/projects/" + utils.RedactedMark + "/zones/a",

		// What names no account of the router: a method path, a chain's account and its number, and
		// prose with a plain word or a short number after "project".
		"google.cloud.resourcemanager.v3.Projects/GetProject":                         "google.cloud.resourcemanager.v3.Projects/GetProject",
		"pkg.v1.projects/ListProjects":                                                "pkg.v1.projects/ListProjects",
		"mempool full for account=cosmos1qyqszqgpqyqszqgpqyqszqgpqyqszqgpjnp7du":      "mempool full for account=cosmos1qyqszqgpqyqszqgpqyqszqgpqyqszqgpjnp7du",
		"/cosmos/auth/v1beta1/accounts/cosmos1qyqszqgpqyqszqgpqyqszqgpqyqszqgpjnp7du": "/cosmos/auth/v1beta1/accounts/cosmos1qyqszqgpqyqszqgpqyqszqgpqyqszqgpjnp7du",
		"account_number: 12 sequence: 3":                                              "account_number: 12 sequence: 3",
		"over the plan's project: please retry later, as the project before you did":  "over the plan's project: please retry later, as the project before you did",
		"the project 2025 roadmap":                                                    "the project 2025 roadmap",
	} {
		require.Equal(t, want, maskAccountText(text), text)
	}
}

// An ErrorInfo metadata key names the router's account when it names a project, a consumer, a
// container, a service or billing account, an account's id or email, a principal, an owner or a
// customer. A bare "account" and "account_number" are a chain's address and number, which the
// client sent.
func TestAccountMetadataKey(t *testing.T) {
	for _, key := range []string{
		"consumer", "consumer_id", "project", "projectNumber", "quota_project_id", "containerInfo",
		"serviceAccount", "service_account_email", "accountId", "account_id", "email", "principal", "owner", "customer", "billingAccount",
	} {
		require.True(t, accountMetadataKey(key), key)
	}
	for _, key := range []string{"account", "account_number", "address", "service", "quota_metric", "quota_limit_value", "method", "reason"} {
		require.False(t, accountMetadataKey(key), key)
	}
}

// A chain's account, which the client sent, and a method path name no account of the router's: on
// a status about the router's account they pass as the node sent them, beside the router's
// consumer id, which is masked.
func TestRedactStatusDetails_KeepsAChainsAccountAndAMethodPath(t *testing.T) {
	sent := []*anypb.Any{
		mustAny(t, &errdetails.ErrorInfo{Reason: "RATE_LIMITED", Domain: "node.example", Metadata: map[string]string{
			"account": "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed", "account_number": "12",
			"method": "google.cloud.resourcemanager.v3.Projects/GetProject", "consumer_id": "acct-77123",
		}}),
		mustAny(t, &errdetails.DebugInfo{Detail: "mempool full for account=cosmos1qyqszqgpqyqszqgpqyqszqgpqyqszqgpjnp7du; see /cosmos/auth/v1beta1/accounts/cosmos1qyqszqgpqyqszqgpqyqszqgpqyqszqgpjnp7du"}),
	}

	got := redactStatusDetails(codes.ResourceExhausted, sent)

	require.Len(t, got, 2)
	var info errdetails.ErrorInfo
	require.NoError(t, got[0].UnmarshalTo(&info))
	require.Equal(t, map[string]string{
		"account": "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed", "account_number": "12",
		"method": "google.cloud.resourcemanager.v3.Projects/GetProject", "consumer_id": utils.RedactedMark,
	}, info.GetMetadata())
	require.Same(t, sent[1], got[1], "a chain's account comes back as sent")
}

// Google's SERVICE_DISABLED refusal names the project in prose too: its LocalizedMessage says the API
// "has not been used in project <number>". The number is masked there as in the url beside it.
func TestRedactStatusDetails_MasksTheProjectARefusalNamesInProse(t *testing.T) {
	sent := []*anypb.Any{mustAny(t, &errdetails.LocalizedMessage{Locale: "en-US", Message: "Node API has not been used in project 123456789 before or it is disabled. " +
		"Enable it by visiting https://console.developers.google.com/apis/api/node.googleapis.com/overview?project=123456789 then retry."})}

	got := redactStatusDetails(codes.PermissionDenied, sent)

	require.Len(t, got, 1)
	var localized errdetails.LocalizedMessage
	require.NoError(t, got[0].UnmarshalTo(&localized))
	require.Equal(t, "Node API has not been used in project "+utils.RedactedMark+" before or it is disabled. "+
		"Enable it by visiting https://console.developers.google.com/apis/api/node.googleapis.com/overview?project="+utils.RedactedMark+" then retry.", localized.GetMessage())
	require.False(t, namesTheAccount(t, got))
}
