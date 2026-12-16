package utils

import (
	"encoding/base64"
	"encoding/json"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"unicode"
)

// Redaction by value (MAG-4863). RedactSecrets' url shapes cannot see a key once it leaves its
// url: a node that answers "invalid api key <key>" or "Cannot POST /v2/<key>", or a scheme-less
// address with a dotless host. The router knows every secret it was configured with, so it looks
// for those values themselves, in every outgoing text that RedactSecrets covers.

// minSecretLen is the shortest value treated as a secret. Shorter than any provider key format,
// and a shorter value would start replacing ordinary words and numbers in every log line.
const minSecretLen = 8

// minDigitlessSecretLen is the shortest url path segment or query value without a digit treated
// as a secret. Network and chain names in node paths ("ethereum-mainnet", 16) have no digit and
// are not secrets; a provider key has a digit, or is long enough to pass this anyway.
const minDigitlessSecretLen = 20

type secretRedactor struct {
	values   map[string]struct{}
	replacer *strings.Replacer
	// formsWithByte lists, for each byte, the forms the replacer replaces that hold it, so a cut
	// can tell whether a registered value runs across it (covers).
	formsWithByte [256][]string
	// longestForm is the length of the longest form the replacer replaces.
	longestForm int
}

var (
	configuredSecrets   atomic.Pointer[secretRedactor]
	configuredSecretsMu sync.Mutex
)

// RegisterSecrets adds values the configuration names as credentials (an auth header value, an
// auth-query value, a url password). Each value of at least minSecretLen characters is redacted
// from then on, in every text RedactSecrets handles. Meant for start-up; safe at any time.
func RegisterSecrets(values ...string) {
	registerSecrets(values, CountsAsSecret)
}

// CountsAsSecret reports whether RegisterSecrets keeps v: a value of at least minSecretLen
// characters.
func CountsAsSecret(v string) bool { return len(v) >= minSecretLen }

// RegisterSecretCandidates adds values that sit where a credential may sit but often does not: a
// url path segment or query value. Each counts only when it looks like a key: at least
// minSecretLen characters with a digit, or minDigitlessSecretLen characters without one.
func RegisterSecretCandidates(values ...string) {
	registerSecrets(values, looksLikeSecret)
}

// LooksLikeSecret reports whether a value that sits where a credential may sit counts as one, as
// RegisterSecretCandidates counts it.
func LooksLikeSecret(v string) bool { return looksLikeSecret(v) }

func looksLikeSecret(v string) bool {
	if len(v) >= minDigitlessSecretLen {
		return true
	}
	return len(v) >= minSecretLen && strings.IndexFunc(v, unicode.IsDigit) >= 0
}

func registerSecrets(values []string, counts func(string) bool) {
	configuredSecretsMu.Lock()
	defer configuredSecretsMu.Unlock()

	current := configuredSecrets.Load()
	merged := map[string]struct{}{}
	if current != nil {
		for v := range current.values {
			merged[v] = struct{}{}
		}
	}
	added := false
	for _, v := range values {
		if !counts(v) {
			continue
		}
		if _, ok := merged[v]; !ok {
			merged[v] = struct{}{}
			added = true
		}
	}
	if !added {
		return
	}
	configuredSecrets.Store(newSecretRedactor(merged))
}

func newSecretRedactor(values map[string]struct{}) *secretRedactor {
	forms := secretForms(values)
	redactor := &secretRedactor{values: values}
	pairs := make([]string, 0, 2*len(forms))
	for _, f := range forms {
		pairs = append(pairs, f, RedactedMark)
		redactor.longestForm = max(redactor.longestForm, len(f))
		var seen [256]bool
		for i := 0; i < len(f); i++ {
			if c := f[i]; !seen[c] {
				seen[c] = true
				redactor.formsWithByte[c] = append(redactor.formsWithByte[c], f)
			}
		}
	}
	redactor.replacer = strings.NewReplacer(pairs...)
	return redactor
}

// base64Encodings are the alphabets and paddings a secret's base64 form is written in: the
// standard alphabet and the url-safe one, each padded and unpadded.
var base64Encodings = []*base64.Encoding{
	base64.StdEncoding, base64.URLEncoding, base64.RawStdEncoding, base64.RawURLEncoding,
}

// secretForms lists each secret in every form it can take in outgoing text: the secret as given
// and its base64 forms (base64Encodings), each of them as given, percent-encoded (a url, a query),
// and escaped as inside a JSON string, with and without escaped slashes. Longer forms go first, so
// the replacer replaces a secret that contains another whole, and a padded base64 form whole
// rather than around its unpadded start.
func secretForms(values map[string]struct{}) []string {
	forms := map[string]struct{}{}
	for v := range values {
		encodings := make([]string, 0, 1+len(base64Encodings))
		encodings = append(encodings, v)
		for _, encoding := range base64Encodings {
			encodings = append(encodings, encoding.EncodeToString([]byte(v)))
		}
		for _, e := range encodings {
			forms[e] = struct{}{}
			forms[url.QueryEscape(e)] = struct{}{}
			forms[url.PathEscape(e)] = struct{}{}
			if quoted, err := json.Marshal(e); err == nil {
				escaped := string(quoted[1 : len(quoted)-1])
				forms[escaped] = struct{}{}
				forms[strings.ReplaceAll(escaped, "/", `\/`)] = struct{}{}
			}
		}
	}
	ordered := make([]string, 0, len(forms))
	for f := range forms {
		ordered = append(ordered, f)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if len(ordered[i]) != len(ordered[j]) {
			return len(ordered[i]) > len(ordered[j])
		}
		return ordered[i] < ordered[j]
	})
	return ordered
}

// replace replaces every secret r holds in s. A nil r holds none.
func (r *secretRedactor) replace(s string) string {
	if r == nil || s == "" {
		return s
	}
	return r.replacer.Replace(s)
}

// longest returns the length of the longest form r replaces. A nil r holds none.
func (r *secretRedactor) longest() int {
	if r == nil {
		return 0
	}
	return r.longestForm
}

// covers reports whether a form r replaces occurs in s over index k. A cut just after k, or just
// before it, would split that occurrence, and neither part's replacement would match it.
func (r *secretRedactor) covers(s string, k int) bool {
	if r == nil {
		return false
	}
	c := s[k]
	for _, f := range r.formsWithByte[c] {
		for j := 0; j < len(f); j++ {
			if start := k - j; f[j] == c && start >= 0 && start+len(f) <= len(s) && s[start:start+len(f)] == f {
				return true
			}
		}
	}
	return false
}
