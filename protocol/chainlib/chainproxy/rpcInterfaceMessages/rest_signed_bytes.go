package rpcInterfaceMessages

import (
	"encoding/json"
	"net/url"
	"strings"

	"github.com/magma-Devs/smart-router/utils"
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
// Stellar's tx=<envelope>), all of them in one pass over text (redactValues, MAG-6270), and then any
// long run of base64 or hex is (RedactRESTSignedBytes), for bytes the node wrote back in another
// encoding. A body that is neither JSON nor a form (Aptos's BCS, raw CBOR: RESTBodyIsOpaque) is
// taken out whole and by each piece of it that reads as text (RedactOpaqueBody), since neither rule
// reads binary, in the same pass as the values: where a piece, the body and a value overlap, the
// stretch they cover goes under one marker. The values the configuration registered as secrets
// are withheld before all of this (utils.RedactRegisteredSecrets), so that no value or piece taken
// out overlaps one. Redact before cutting a text to a log's length: a cut inside the bytes can leave
// a piece no rule matches. A read's text is returned as is.
func (rm *RestMessage) RedactSignedBytes(text string) string {
	if !rm.CarriesSignedBytes() || text == "" {
		return text
	}
	text = utils.RedactRegisteredSecrets(text)
	patterns := restSignedValueForms(restRequestSignedValues(rm.Msg), len(text))
	if RESTBodyIsOpaque(RESTContentType(rm.GetHeaders()), rm.Msg) {
		whole := string(rm.Msg)
		patterns = append(append(patterns, opaqueBodyPieces(whole)...), whole)
	}
	return RedactRESTSignedBytes(redactValues(text, patterns))
}

// RedactRESTSignedBytes is RedactGraphQLSignedBytes for a REST request or reply, a form-encoded one
// included: each run of base64 or hex longer than 66 characters is replaced with [REDACTED:<n>], n the
// number of characters taken out, and a percent-encoded +, / or = (%2B, %2F, %3D, in either case)
// counts as part of the run (redactSignedBytesRuns). Without it each escape would end a run, and a
// form's envelope (Stellar's tx=<envelope>) would fall into pieces of about 30 characters, each too
// short to match, which a log line then keeps. The REST listener's lines and a traced REST request
// read a body with it before the request is parsed, when only its text is known (MAG-5256).
func RedactRESTSignedBytes(text string) string {
	return redactSignedBytesRuns(text, true)
}

// restSignedValueForms is each of values in every form a text of textLength bytes can hold it in: as
// it is, JSON-escaped (a slash written \/), and form-encoded, each form that differs from the value
// once. A form is never shorter than its value, so a value longer than the text has none.
func restSignedValueForms(values []string, textLength int) []string {
	forms := make([]string, 0, 3*len(values))
	for _, value := range values {
		if len(value) > textLength {
			continue
		}
		forms = append(forms, value)
		if escaped := strings.ReplaceAll(value, "/", `\/`); escaped != value {
			forms = append(forms, escaped)
		}
		if encoded := url.QueryEscape(value); encoded != value {
			forms = append(forms, encoded)
		}
	}
	return forms
}

// restRequestSignedValues is every string value of a REST request's body that can be encoded bytes:
// at least restSignedValueMinLength characters, with a digit or one of + / = in it (a value of
// letters and underscores alone is a word, such as BROADCAST_MODE_SYNC). The body is read as JSON, at
// any depth, or as a form (Stellar's tx=<envelope>, which a node echoes decoded).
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
	return values
}
