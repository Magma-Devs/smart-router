package rpcInterfaceMessages

import (
	"encoding/json"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// restSignedValueMinLength is the shortest value of a REST write's request that a log line's text
// loses. A signed transaction is far longer (a Cosmos tx_bytes, a Sidecar extrinsic, a Stellar
// envelope, a Tron hex); a shorter value is a mode, an amount or a flag, which a node's reason may
// name usefully.
const restSignedValueMinLength = 8

// CarriesSignedBytes reports whether the request carries signed bytes a log line must not: a write
// (IsWrite). A REST read's text is logged as is (chainlib.SignedBytesRedactor).
func (rm *RestMessage) CarriesSignedBytes() bool {
	return rm != nil && rm.IsWrite
}

// RedactSignedBytes takes a REST write's signed bytes out of text, a request, a node's reply or an
// error a log line carries (MAG-5256; Part I R-L logs). A node can echo the transaction it refused,
// so each of the request's own encoded values (restRequestSignedValues: a Cosmos tx_bytes or
// txBytes, a Sidecar tx, a Stellar tx, a Tron transaction) is replaced with [REDACTED:<n>], n its
// length, as the value is, JSON-escaped, or form-encoded (the request's own text when it is a form,
// Stellar's tx=<envelope>), and then any long run of base64 or hex is (RedactRESTSignedBytes), for
// bytes the node wrote back in another encoding. A body that is neither JSON nor a form (Aptos's BCS,
// raw CBOR: RESTBodyIsOpaque) is taken out whole and by each piece of it that reads as text
// (RedactOpaqueBody), since neither rule reads binary. Redact before cutting a text to a log's
// length: a cut inside the bytes can leave a piece no rule matches. A read's text is returned as is.
func (rm *RestMessage) RedactSignedBytes(text string) string {
	if !rm.CarriesSignedBytes() || text == "" {
		return text
	}
	if RESTBodyIsOpaque(RESTContentType(rm.GetHeaders()), rm.Msg) {
		text = RedactOpaqueBody(text, rm.Msg)
	}
	for _, value := range restRequestSignedValues(rm.Msg) {
		for _, written := range []string{value, strings.ReplaceAll(value, "/", `\/`), url.QueryEscape(value)} {
			if strings.Contains(text, written) {
				text = strings.ReplaceAll(text, written, "[REDACTED:"+strconv.Itoa(len(written))+"]")
			}
		}
	}
	return RedactRESTSignedBytes(text)
}

// restSignedBytesRun is graphQLSignedBytesRun for a REST request's text, which can be a form (MAG-5256:
// Stellar's tx=<envelope>, base64 written form-encoded): a percent-encoded +, / or = (%2B, %2F, %3D,
// in either case) is part of the run too. Without it each escape ends a run, and an envelope falls
// into pieces of about 30 characters, each too short to match, which a log line then keeps.
var restSignedBytesRun = regexp.MustCompile(`(?:[A-Za-z0-9+/=]|\\/|\\u00(?:2[bBfF]|3[dD])|%(?:2[bBfF]|3[dD])){67,}`)

// RedactRESTSignedBytes is RedactGraphQLSignedBytes for a REST request or reply, a form-encoded one
// included: any run of base64 or hex longer than 66 characters is replaced with [REDACTED:<n>], n
// the number of characters taken out. The REST listener's lines and a traced REST request read a body
// with it before the request is parsed, when only its text is known (MAG-5256).
func RedactRESTSignedBytes(text string) string {
	if len(text) < 67 {
		return text
	}
	return restSignedBytesRun.ReplaceAllStringFunc(text, func(run string) string {
		if !strings.ContainsAny(run, "0123456789+/=") {
			return run
		}
		return "[REDACTED:" + strconv.Itoa(len(run)) + "]"
	})
}

// restRequestSignedValues is every string value of a REST request's body that can be encoded bytes,
// longest first: at least restSignedValueMinLength characters, with a digit or one of + / = in it (a
// value of letters and underscores alone is a word, such as BROADCAST_MODE_SYNC). The body is read
// as JSON, at any depth, or as a form (Stellar's tx=<envelope>, which a node echoes decoded).
func restRequestSignedValues(body []byte) []string {
	var values []string
	keep := func(value string) {
		if len(value) >= restSignedValueMinLength && strings.ContainsAny(value, "0123456789+/=") {
			values = append(values, value)
		}
	}
	var document any
	if err := json.Unmarshal(body, &document); err == nil {
		var walk func(node any)
		walk = func(node any) {
			switch typed := node.(type) {
			case string:
				keep(typed)
			case []any:
				for _, item := range typed {
					walk(item)
				}
			case map[string]any:
				for _, item := range typed {
					walk(item)
				}
			}
		}
		walk(document)
	} else if form, err := url.ParseQuery(string(body)); err == nil {
		for _, list := range form {
			for _, value := range list {
				keep(value)
			}
		}
	}
	sort.Slice(values, func(i, j int) bool { return len(values[i]) > len(values[j]) })
	return values
}
