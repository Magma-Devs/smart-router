package routersession

import (
	"bytes"
	"regexp"
	"strings"

	"github.com/magma-Devs/smart-router/utils"
	// Registers the google.rpc detail types (ErrorInfo, BadRequest, RetryInfo, ...), so
	// redactStatusDetails can read the details nodes send in practice field by field.
	_ "google.golang.org/genproto/googleapis/rpc/errdetails"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	protov2 "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"
)

// grpcStatusDetailsTrailer is the trailer a status's details travel in on the wire. grpc-go
// hands it to the caller in the trailer metadata as well as inside the status.
const grpcStatusDetailsTrailer = "grpc-status-details-bin"

// Status rebuilds the status the node answered with: its code, its message and its details
// (MAG-5129). Details that do not read back are left off; the code and the message stand alone.
func (r *GRPCNodeErrorResponse) Status() *status.Status {
	answered := status.New(codes.Code(r.ErrorCode), r.ErrorMessage)
	if len(r.ErrorDetails) == 0 {
		return answered
	}
	var carried spb.Status
	if err := protov2.Unmarshal(r.ErrorDetails, &carried); err != nil || len(carried.GetDetails()) == 0 {
		return answered
	}
	withDetails := answered.Proto()
	withDetails.Details = carried.GetDetails()
	return status.FromProto(withDetails)
}

// ClientStatus is the status a client gets for st, a node's status the router passes on: st's code,
// its message with the router's secrets withheld (utils.RedactSecrets), and its details masked for
// st's code (redactStatusDetails), as a unary node error's are (MAG-5129). The streaming path ends a
// client's stream with it when the node refuses the request.
func ClientStatus(st *status.Status) *status.Status {
	passed := st.Proto()
	passed.Message = utils.RedactSecrets(passed.GetMessage())
	passed.Details = redactStatusDetails(st.Code(), passed.GetDetails())
	return status.FromProto(passed)
}

// marshalStatusDetails serializes details as a google.rpc.Status holding only them, the shape
// GRPCNodeErrorResponse.ErrorDetails carries. nil when there are none.
func marshalStatusDetails(details []*anypb.Any) []byte {
	if len(details) == 0 {
		return nil
	}
	encoded, err := protov2.Marshal(&spb.Status{Details: details})
	if err != nil {
		return nil
	}
	return encoded
}

// redactStatusDetails withholds the credentials in the details a node attached to its status: a node
// that repeats the url it was called on, or the key, must not hand the operator's key to the caller
// (MAG-4863). It removes credentials only (utils.RedactCredentials: the configured secrets, a url's
// userinfo, and a url part that looks like a key) and changes nothing else, so a gRPC method name or
// a type url in a detail reaches the caller as the node wrote it, which utils.RedactSecrets, the
// message's masking, would cut as if it were a url (MAG-5129).
//
// On a status about the router's own account, PERMISSION_DENIED, UNAUTHENTICATED or
// RESOURCE_EXHAUSTED (accountStatusCodes), the account the details name is masked the same way: a
// project number, a consumer id, an account email (detailMasker.accounts). The code, the message and
// the rest of the details pass as the node sent them (MAG-5134, Part III §4 and §6).
//
// A detail of a type the router knows has every string in it masked in place (redactMessage), and
// is encoded again only when one changed. What cannot be read as text — bytes, a field the
// router's copy of the type does not know, a detail of a type it does not know at all — is kept as
// sent when masking its bytes as text changes nothing, and the detail is left off otherwise. A
// detail that holds nothing to mask comes back byte for byte.
func redactStatusDetails(code codes.Code, details []*anypb.Any) []*anypb.Any {
	if len(details) == 0 {
		return nil
	}
	masker := detailMasker{accounts: accountStatusCodes[code]}
	kept := make([]*anypb.Any, 0, len(details))
	for _, detail := range details {
		message, err := detail.UnmarshalNew()
		if err != nil {
			if value := detail.GetValue(); masker.bytesHoldNothing(value) {
				kept = append(kept, detail)
			}
			continue
		}
		changed, keep := masker.redactMessage(message.ProtoReflect(), 0)
		if !keep {
			continue
		}
		if !changed {
			kept = append(kept, detail)
			continue
		}
		value, err := protov2.Marshal(message)
		if err != nil {
			continue
		}
		kept = append(kept, &anypb.Any{TypeUrl: detail.GetTypeUrl(), Value: value})
	}
	return kept
}

// maxNestedAnyDepth bounds how many Anys deep redactMessage reads a detail. Each nested Any is
// decoded on its own, so the decoder's own recursion limit does not bound the chain; a detail
// nested deeper is left off rather than read without a bound.
const maxNestedAnyDepth = 8

// redactMessage masks the secrets in every string m holds: string fields, in nested messages and
// lists, map keys and map values, and the message a nested Any carries (redactNestedAny). changed
// reports a change. keep is false when m holds a secret that cannot be masked in place — in bytes,
// or in a field or a nested Any the router cannot read — or nests Anys deeper than
// maxNestedAnyDepth; the detail is then left off.
func (masker detailMasker) redactMessage(m protoreflect.Message, anyDepth int) (changed, keep bool) {
	if !masker.bytesHoldNothing(m.GetUnknown()) {
		return false, false
	}
	if m.Descriptor().FullName() == anyFullName {
		return masker.redactNestedAny(m, anyDepth+1)
	}
	keep = true
	m.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		var fieldChanged bool
		switch {
		case field.IsList():
			fieldChanged, keep = masker.redactList(field, value.List(), anyDepth)
		case field.IsMap():
			fieldChanged, keep = masker.redactMap(field, value.Map(), anyDepth)
		default:
			var masked protoreflect.Value
			masked, fieldChanged, keep = masker.redactValue(field, value, anyDepth)
			if keep && fieldChanged {
				m.Set(field, masked)
			}
		}
		changed = changed || fieldChanged
		return keep
	})
	return changed, keep
}

// redactList masks every element of a repeated field (redactValue).
func (masker detailMasker) redactList(field protoreflect.FieldDescriptor, list protoreflect.List, anyDepth int) (changed, keep bool) {
	for i := 0; i < list.Len(); i++ {
		masked, elementChanged, elementKeep := masker.redactValue(field, list.Get(i), anyDepth)
		if !elementKeep {
			return changed, false
		}
		if elementChanged {
			list.Set(i, masked)
			changed = true
		}
	}
	return changed, true
}

// redactMap masks every value of a map field (redactValue), and every string key: a node chooses
// its keys as freely as its values (ErrorInfo.metadata). On a status about the router's account, an
// ErrorInfo metadata value whose key names the account is masked whole (accountMetadataKey). A
// masked key replaces the entry after the walk, since a map may change only under its current key
// while it is ranged.
func (masker detailMasker) redactMap(field protoreflect.FieldDescriptor, entries protoreflect.Map, anyDepth int) (changed, keep bool) {
	type entry struct {
		key   protoreflect.MapKey
		value protoreflect.Value
	}
	all := make([]entry, 0, entries.Len())
	entries.Range(func(key protoreflect.MapKey, value protoreflect.Value) bool {
		all = append(all, entry{key, value})
		return true
	})
	for _, e := range all {
		masked, entryChanged, entryKeep := masker.redactValue(field.MapValue(), e.value, anyDepth)
		if !entryKeep {
			return changed, false
		}
		if masker.accounts && field.FullName() == errorInfoMetadata && accountMetadataKey(e.key.String()) && e.value.String() != utils.RedactedMark {
			masked, entryChanged = protoreflect.ValueOfString(utils.RedactedMark), true
		}
		key := e.key
		if field.MapKey().Kind() == protoreflect.StringKind {
			if text := masker.maskText(key.String()); text != key.String() {
				entries.Clear(key)
				key = protoreflect.ValueOfString(text).MapKey()
				entryChanged = true
			}
		}
		if entryChanged {
			entries.Set(key, masked)
			changed = true
		}
	}
	return changed, true
}

// redactValue masks one value of field: a string through maskText, a message in place
// (redactMessage, so masked is the value itself). changed reports a change, and keep false a secret
// that cannot be masked in place: bytes are not text, so bytes that hold one leave the detail off.
func (masker detailMasker) redactValue(field protoreflect.FieldDescriptor, value protoreflect.Value, anyDepth int) (masked protoreflect.Value, changed, keep bool) {
	switch field.Kind() {
	case protoreflect.StringKind:
		if text := masker.maskText(value.String()); text != value.String() {
			return protoreflect.ValueOfString(text), true, true
		}
	case protoreflect.BytesKind:
		return value, false, masker.bytesHoldNothing(value.Bytes())
	case protoreflect.MessageKind, protoreflect.GroupKind:
		changed, keep := masker.redactMessage(value.Message(), anyDepth)
		return value, changed, keep
	}
	return value, false, true
}

// redactNestedAny masks the message an Any carries, decoded and packed again under the Any's own
// type url. The type url is left as sent: it reads as a url ("type.googleapis.com/google.rpc.
// ErrorInfo"), and masking would cut it. A message of a type the router cannot decode is kept only
// when its bytes hold nothing to withhold.
func (masker detailMasker) redactNestedAny(m protoreflect.Message, anyDepth int) (changed, keep bool) {
	if anyDepth > maxNestedAnyDepth {
		return false, false
	}
	fields := m.Descriptor().Fields()
	typeURLField, valueField := fields.ByName("type_url"), fields.ByName("value")
	carried := &anypb.Any{TypeUrl: m.Get(typeURLField).String(), Value: m.Get(valueField).Bytes()}
	inner, err := carried.UnmarshalNew()
	if err != nil {
		return false, masker.bytesHoldNothing(carried.GetValue())
	}
	innerChanged, innerKeep := masker.redactMessage(inner.ProtoReflect(), anyDepth)
	if !innerKeep || !innerChanged {
		return false, innerKeep
	}
	value, err := protov2.Marshal(inner)
	if err != nil {
		return false, false
	}
	m.Set(valueField, protoreflect.ValueOfBytes(value))
	return true, true
}

// bytesHoldNothing reports whether masking b as text (maskText) would leave it as it is. Bytes cannot
// be masked in place, since the text in them cannot be told from the rest. A type url inside them
// ("type.googleapis.com/google.rpc.ErrorInfo", as a vendor detail wrapping a standard one carries)
// is not a credential, and keeps the detail. With accounts, b holds something to mask when it names
// an account in any form maskAccountText reads (accountInBytes).
func (masker detailMasker) bytesHoldNothing(b []byte) bool {
	if !bytes.Equal(utils.RedactCredentialsBytes(b), b) {
		return false
	}
	return !masker.accounts || !accountInBytes(b)
}

// detailMasker masks a node's status details for the client (redactStatusDetails): their credentials
// always, and with accounts, the router's account they name as well.
type detailMasker struct {
	accounts bool
}

// maskText masks the credentials in s (utils.RedactCredentials) and, with accounts, the account
// identifiers in it (maskAccountText).
func (masker detailMasker) maskText(s string) string {
	s = utils.RedactCredentials(s)
	if masker.accounts {
		s = maskAccountText(s)
	}
	return s
}

// accountStatusCodes are the codes whose status is about the router's own account: its credentials
// refused, or its quota spent. Their details name the account (a project number, a consumer id, an
// account email), which is the router's, and is masked as its credentials are (MAG-5134).
var accountStatusCodes = map[codes.Code]bool{
	codes.PermissionDenied:  true,
	codes.Unauthenticated:   true,
	codes.ResourceExhausted: true,
}

// errorInfoMetadata is ErrorInfo's metadata map, whose values accountMetadataKey reads by key.
const errorInfoMetadata protoreflect.FullName = "google.rpc.ErrorInfo.metadata"

// accountMetadataKey reports whether an ErrorInfo metadata key names the account its value holds:
// "consumer", "project", "projectNumber", "containerInfo", "serviceAccount", "accountId", "email",
// "principal", "owner", "customer", "billingAccount", in any case and spelling. A bare "account" or
// "account_number" names a chain's address or number, which the client sent, and is not one.
func accountMetadataKey(key string) bool {
	normalized := strings.Map(func(r rune) rune {
		if r == '_' || r == '-' || r == '.' {
			return -1
		}
		return r
	}, strings.ToLower(key))
	for _, word := range []string{"consumer", "project", "container", "serviceaccount", "accountid", "email", "principal", "owner", "customer", "billing"} {
		if strings.Contains(normalized, word) {
			return true
		}
	}
	return false
}

// The forms text names an account in (maskAccountText), in any case: the kind, kept with its
// separator, then the id, which is masked. A kind after a dot ("v3.Projects/GetProject",
// "pkg.v1.projects/ListProjects") is a method path, and a bare "account" is a chain's address, which
// the client sent: neither is read.
const (
	// accountNameKind names an account by its resource name or a url's parameter: "projects/123",
	// "project:my-app", "?project=123", "consumers/…", "billingAccounts/…", "serviceAccounts/…",
	// "organizations/…", "folders/…".
	accountNameKind = `(?:projects?|consumers?|billing_?accounts?|service_?accounts?|organizations?|folders?)`
	// accountKeyKind names an account's number or id by a key: "project_number", "projectId",
	// "quota_project_id", "consumer_id", "accountId".
	accountKeyKind = `(?:project_?(?:number|id)|consumer_?id|account_?id)`
	// accountIDChars is what an id is made of, up to the next separator.
	accountIDChars = `[^/?#&\s'",;()\[\]{}<>]`
)

// accountForms are the forms, in the order maskAccountText applies them: each is a kind with its
// separator, then the id.
var accountForms = [][2]string{
	// A JSON text's quoted key, and its whole value: "project": "my-app", "consumer": "projects/123".
	{`(?:` + accountNameKind + `|` + accountKeyKind + `)"\s*[:=]\s*"`, `[^"\\]+`},
	// A resource name or a url's parameter: "projects/123", "project:my-app", "?project=123".
	{accountNameKind + `[/:=]`, accountIDChars + `+`},
	// A key, with or without spaces: "project_number:123", "quota_project_id: my-app".
	{accountKeyKind + `\s*[:=]\s*`, accountIDChars + `+`},
	// Prose: "used in project 123456789012", "Project number 123456789012". A plain word after
	// "project" is prose, and stays.
	{`project(?: number)? +`, `[0-9]{6,}`},
	// Prose: "Project ID my-app-42".
	{`project id +`, `[a-z][a-z0-9-]{4,28}[a-z0-9]`},
}

var (
	// accountEmail is an email address: an account's, in a detail about the router's account.
	accountEmail = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9\-]+(?:\.[A-Za-z0-9\-]+)*\.[A-Za-z]{2,}`)
	// accountReferences are accountForms in text: a form starts the text, or follows a character that
	// is not a letter, a digit or a dot ("quota_project_id" and "gcp_project=" are read).
	accountReferences = func() []*regexp.Regexp {
		compiled := make([]*regexp.Regexp, 0, len(accountForms))
		for _, form := range accountForms {
			compiled = append(compiled, regexp.MustCompile(`(?i)(^|[^.A-Za-z0-9])(`+form[0]+`)(`+form[1]+`)`))
		}
		return compiled
	}()
	// accountReferenceInBytes is any of accountForms with nothing required before it (accountInBytes).
	accountReferenceInBytes = func() *regexp.Regexp {
		alternatives := make([]string, 0, len(accountForms))
		for _, form := range accountForms {
			alternatives = append(alternatives, form[0]+form[1])
		}
		return regexp.MustCompile(`(?i)` + strings.Join(alternatives, "|"))
	}()
)

// accountInBytes reports whether b, a detail's encoded bytes, names an account in a form
// maskAccountText masks. The byte before a string in an encoding is its length or a field's tag, and
// can be a letter or a digit, which a word boundary would read as part of the name: here nothing is
// required before the name. A false match only leaves off a detail the router cannot read.
func accountInBytes(b []byte) bool {
	return accountEmail.Match(b) || accountReferenceInBytes.Match(b)
}

// maskAccountText masks the account identifiers in s: every email address, and the id in every
// account reference (accountReferences). The rest of s is kept as written.
func maskAccountText(s string) string {
	s = accountEmail.ReplaceAllString(s, utils.RedactedMark)
	for _, reference := range accountReferences {
		s = reference.ReplaceAllString(s, "${1}${2}"+utils.RedactedMark)
	}
	return s
}

var anyFullName = (&anypb.Any{}).ProtoReflect().Descriptor().FullName()

// WithoutStatusDetails is a reply's trailer metadata without grpc-status-details-bin. The details
// travel inside the status, masked (redactStatusDetails); the raw copy must not travel beside it,
// whatever a spec lists. A stream the node ends with a refusal sends its trailers back the same way
// (MAG-5853).
func WithoutStatusDetails(trailers metadata.MD) metadata.MD {
	if _, ok := trailers[grpcStatusDetailsTrailer]; !ok {
		return trailers
	}
	kept := trailers.Copy()
	delete(kept, grpcStatusDetailsTrailer)
	return kept
}
