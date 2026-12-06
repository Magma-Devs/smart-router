package utils

import (
	"regexp"
	"sort"
	"strings"
)

// RedactedMark stands in for any withheld value.
const RedactedMark = "[redacted]"

// RedactedURLMark replaces the credential-bearing tail of a url. It is a path
// segment so a redacted url still reads as a url in logs and error text.
const RedactedURLMark = "/" + RedactedMark

// urlStop and queryStop are the characters that end a url inside text. The match
// stops at ",;)" as well as at quotes and brackets so a url embedded in a log
// attribute list ("{url:https://host/p,method:eth_call}") does not swallow what
// follows it, and the host — all this needs to identify — always precedes them.
// A query is the exception for ";": Go's HTTP client sends "?a=1;apikey=<key>"
// as is, so inside a query ";" is part of the url (MAG-4863).
//
// CutMiddleRedacted redacts the parts of a text apart, cut where these patterns cannot reach. It
// reads two things off them: no match holds whitespace, "," or a brace, the quoted query value
// included (cutSplit), and every match holds a scheme's or a port's ":", a dot between host labels,
// or "localhost" (anchorAt, and mayHoldURL, which skips the patterns for text with none of them). A
// pattern that breaks either must be reflected there.
const (
	urlStop   = `\s"'` + "`" + `<>\\^{}|\[\],;)`
	queryStop = `\s"'` + "`" + `<>\\^{}|\[\],)`
)

// queryChar matches one character of a query, or a quoted query value whole: a quote that follows
// "=" opens a value and the next one closes it, as when a client sends a JSON-quoted string parameter
// raw ("abci_query?path="/store/acc/key"&key=v"). A value holds no space, because a url holds no raw
// space; a quote that never closes still ends the url. The quoted form is the first alternative
// because the match is leftmost-first: the single-character form would take the "=" alone, and the
// quote would end the match.
//
// A quoted value holds none of ",{}[]" either: a url at the end of a JSON string whose query ends in
// "=" (an empty value, base64 padding) is followed by the string's closing quote, and the next quote
// is the next key's, which a quoted value must not reach, or a redacted JSON body would lose that key.
//
// The same value with its quotes escaped, `=\"…\"`, is read whole too, as Go's url.Error writes its
// url with %q. It keeps the raw form's bounds, and holds a backslash only as an escaped one ("\\"),
// as %q writes it, so it ends at the first escaped quote. An escaped quote followed by a "," or a
// brace opens no value either, so a JSON string that holds JSON keeps its keys.
const queryChar = `(?:="[^"\s,{}\[\]]*"|=\\"(?:[^"\\\s,{}\[\]]|\\\\)*\\"|[^` + queryStop + `])`

// urlInText matches a scheme-qualified url inside arbitrary text. Anchoring on
// "://" keeps prose and scheme-less identifiers — a host:port listen address, a
// provider name, a "dial tcp 10.0.0.1:443" — untouched.
var urlInText = regexp.MustCompile(`[a-zA-Z][a-zA-Z0-9+.\-]*://[^` + urlStop + `?]+(?:\?` + queryChar + `*)?`)

// escapedURLInText matches a url whose slashes are escaped, as JSON allows
// ("https:\/\/host\/v2\/<key>"). A backslash is part of the match only in "\/",
// so the one that escapes a closing quote ends it and the JSON stays valid.
var escapedURLInText = regexp.MustCompile(`[a-zA-Z][a-zA-Z0-9+.\-]*:\\/\\/(?:[^` + queryStop + `]|\\/)+`)

// schemeLessURLInText matches a credential-bearing scheme-less node url while
// requiring a recognizable host. That keeps ordinary prose, provider names,
// provider addresses and bare host:port values untouched.
var schemeLessURLInText = regexp.MustCompile(`\b(?:(?:localhost|(?:[a-zA-Z0-9-]+\.)+[a-zA-Z0-9-]+)(?::[0-9]+)?|[a-zA-Z0-9-]+:[0-9]+)(?:[/#][^` + urlStop + `?]*(?:\?` + queryChar + `*)?|\?` + queryChar + `+)`)

// grpcMethodName is a gRPC method's full name, "pkg.v1.Service/Method", as schemeLessURLInText
// matches it after the "/" a gRPC path starts with: a dotted package that starts lowercase, a service
// that starts with a capital, and a single method segment that starts with a capital and holds
// letters and "_" only, with nothing after it but a sentence's "." or ":".
var grpcMethodName = regexp.MustCompile(`^[a-z][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*\.[A-Z][A-Za-z0-9_]*/[A-Z][A-Za-z_]*[.:]?$`)

// redactSchemeLessURLs is the scheme-less url pass: each schemeLessURLInText match in s, rewritten
// with RedactURL (redactSchemeLessURLAt). before is the byte before s in a longer text, 0 for none.
func redactSchemeLessURLs(before byte, s string) string {
	matches := schemeLessURLInText.FindAllStringIndex(s, -1)
	if len(matches) == 0 {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	last := 0
	for _, m := range matches {
		b.WriteString(s[last:m[0]])
		b.WriteString(redactSchemeLessURLAt(before, s, m[0], m[1]))
		last = m[1]
	}
	b.WriteString(s[last:])
	return b.String()
}

// redactSchemeLessURLAt is RedactURL for the schemeLessURLInText match s[start:end], or the match as it
// is when it is a gRPC method's full name (grpcMethodName) right after a "/", the path a gRPC node
// writes in its message ("Method /pkg.v1.Service/Method is not allowed"), so the message still says
// which method it was about. The choice reads the match and the one byte before it: s[start-1], or
// before for a match at the start of s. CutMiddleRedacted can cut a text right after that "/", so it
// passes each part the byte before it (redactPart).
func redactSchemeLessURLAt(before byte, s string, start, end int) string {
	if start > 0 {
		before = s[start-1]
	}
	if before == '/' && grpcMethodName.MatchString(s[start:end]) {
		return s[start:end]
	}
	return RedactURL(s[start:end])
}

// RedactURL reduces one url to scheme://host[:port]. Upstream vendors carry the
// api key in the userinfo, the path (".../v2/<key>") or the query
// ("?apikey=<key>"), so everything past the host is dropped wholesale — a
// heuristic that kept "harmless-looking" segments would eventually keep a key.
//
// Scheme-less urls ("host/v2/<key>") are handled too: the config accepts them
// and the direct-connection layer resolves the scheme from the api-interface.
func RedactURL(raw string) string {
	if raw == "" {
		return raw
	}

	scheme, rest := "", raw
	if i := strings.Index(raw, "://"); i >= 0 {
		scheme, rest = raw[:i+3], raw[i+3:]
	}

	authority := rest
	rest = ""
	if i := strings.IndexAny(authority, "/?#"); i >= 0 {
		authority, rest = authority[:i], authority[i:]
	}

	// "user:pass@host" keeps only "host".
	if i := strings.LastIndex(authority, "@"); i >= 0 {
		authority = authority[i+1:]
	}

	if authority == "" {
		return scheme
	}
	// A bare "/" carries nothing, so it survives rather than becoming a mark.
	if rest == "" || rest == "/" {
		return scheme + authority + rest
	}
	return scheme + authority + RedactedURLMark
}

// RedactIfURL redacts s only when it looks like a url — it carries a "://"
// scheme, or a path/query/fragment delimiter. Anything else comes back
// untouched, which matters where the input is a url OR an identifier: a
// provider address ("provider@provider") is not a url, and RedactURL would read its
// "@" as userinfo and drop the prefix.
func RedactIfURL(s string) string {
	if strings.Contains(s, "://") || strings.ContainsAny(s, "/?#") {
		return RedactURL(s)
	}
	return s
}

// ReplaceURLs replaces each url in s that carries a "://" scheme, its host included, with
// replacement. RedactSecrets keeps a url's host, which a log line should name; a reply the router
// writes itself names no node at all (MAG-5200).
func ReplaceURLs(s, replacement string) string {
	if !strings.Contains(s, "://") {
		return s
	}
	return urlInText.ReplaceAllLiteralString(s, replacement)
}

// RedactSecrets withholds every secret in s: each value the configuration
// registered (RegisterSecrets), in any form, and then every url, rewritten with
// RedactURL. Use it on any text that may have picked up a secret indirectly — an
// error from net/http, whose *url.Error message embeds the full request url (Go
// masks only the userinfo password), a message that interpolated a node-url, or
// a body a node sent back.
//
// The url pass runs only on text that may hold a url (mayHoldURL), which keeps it
// near-free for the log lines that hold none, nearly all of them, a provider
// name with its interface ("prov-1/jsonrpc") and a dotless REST path included.
func RedactSecrets(s string) string {
	return redactSecretsWith(configuredSecrets.Load(), s)
}

// redactSecretsWith is RedactSecrets with the registered values r holds, so the parts of one text
// that CutMiddleRedacted redacts apart all see the same values.
func redactSecretsWith(r *secretRedactor, s string) string {
	return redactSecretsAfter(r, 0, s)
}

// redactSecretsAfter is redactSecretsWith for s, a part of a longer text that follows the byte before
// (0 for none): the scheme-less url pass reads the byte before a match (redactSchemeLessURLAt), and
// for a match at the start of s that byte is before.
func redactSecretsAfter(r *secretRedactor, before byte, s string) string {
	s = r.replace(s)
	if !strings.ContainsAny(s, "/?#") {
		return s
	}
	redacted := s
	if mayHoldURL(s) {
		if strings.Contains(redacted, `:\/\/`) {
			redacted = escapedURLInText.ReplaceAllStringFunc(redacted, redactEscapedURL)
		}
		redacted = urlInText.ReplaceAllStringFunc(redacted, RedactURL)
		redacted = redactSchemeLessURLs(before, redacted)
	}
	if strings.Contains(redacted, RedactedURLMark+RedactedMark) {
		redacted = repeatedURLMark.ReplaceAllString(redacted, RedactedURLMark)
	}
	return redacted
}

// mayHoldURL reports whether s holds a byte every url the patterns match holds (anchorAt): the ":"
// of a scheme or a port, the "." between host labels, or "localhost". Text with none of them, which
// a "/" alone does not change, is left to the mark pass.
func mayHoldURL(s string) bool {
	return strings.ContainsAny(s, ":.") || strings.Contains(s, "localhost")
}

// repeatedURLMark is a url mark followed by more marks. A registered secret inside a url is
// replaced first, and the url pass stops at the "[" of that mark, so it cuts the url just before
// the mark and leaves it standing after its own: "https://host/[redacted][redacted]".
var repeatedURLMark = regexp.MustCompile(regexp.QuoteMeta(RedactedURLMark) + `(?:` + regexp.QuoteMeta(RedactedMark) + `)+`)

// redactEscapedURL is RedactURL for a url whose slashes are escaped.
func redactEscapedURL(escaped string) string {
	return strings.ReplaceAll(RedactURL(strings.ReplaceAll(escaped, `\/`, "/")), "/", `\/`)
}

// RedactSecretsErr returns err with its message redacted, preserving the cause
// so errors.Is/As still traverse it. Returns err unchanged when it holds no url.
func RedactSecretsErr(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	redacted := RedactSecrets(msg)
	if redacted == msg {
		return err
	}
	return &wrappedRouterError{msg: redacted, cause: err}
}

// safeHeaderValues names the headers whose values may be logged. Everything else
// is withheld, because auth header names are operator-configured per node-url
// (auth-config.auth-headers) and inbound requests carry the caller's own
// credentials — no deny-list can enumerate either. Header NAMES are always
// logged, so a redacted line still shows what was sent.
var safeHeaderValues = map[string]struct{}{
	"accept": {}, "accept-encoding": {}, "accept-language": {}, "allow": {},
	"cache-control": {}, "connection": {}, "content-encoding": {},
	"content-language": {}, "content-length": {}, "content-type": {},
	"date": {}, "expect": {}, "host": {}, "keep-alive": {}, "server": {},
	"te": {}, "trailer": {}, "transfer-encoding": {}, "upgrade": {},
	"user-agent": {}, "vary": {}, "via": {},
}

// IsSensitiveHeader reports whether a header's value must be withheld from logs.
// Fails closed: anything not explicitly known-safe is sensitive.
func IsSensitiveHeader(name string) bool {
	_, safe := safeHeaderValues[strings.ToLower(strings.TrimSpace(name))]
	return !safe
}

// RedactHeaderValue returns value when the header is known-safe to log, and the
// redaction mark otherwise.
func RedactHeaderValue(name, value string) string {
	if IsSensitiveHeader(name) {
		return RedactedMark
	}
	return value
}

// RedactHeaders renders a header map for logging with sensitive values withheld.
// Takes the unnamed map type so http.Header and grpc metadata.MD both assign to
// it. Output is sorted by name — map iteration order would otherwise make log
// lines differ run to run.
func RedactHeaders(h map[string][]string) string {
	names := make([]string, 0, len(h))
	for name := range h {
		names = append(names, name)
	}
	sort.Strings(names)

	var b strings.Builder
	b.WriteByte('{')
	for i, name := range names {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(name)
		b.WriteByte(':')
		if IsSensitiveHeader(name) {
			b.WriteString(RedactedMark)
			continue
		}
		b.WriteString(strings.Join(h[name], ","))
	}
	b.WriteByte('}')
	return b.String()
}

// RedactHeaderMap is RedactHeaders for a single-valued header map.
func RedactHeaderMap(h map[string]string) string {
	names := make([]string, 0, len(h))
	for name := range h {
		names = append(names, name)
	}
	sort.Strings(names)

	var b strings.Builder
	b.WriteByte('{')
	for i, name := range names {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(name)
		b.WriteByte(':')
		b.WriteString(RedactHeaderValue(name, h[name]))
	}
	b.WriteByte('}')
	return b.String()
}

// RedactSecretsBytes is RedactSecrets for a body. It returns b itself when there is nothing to
// withhold, so a body without secrets is not copied.
func RedactSecretsBytes(b []byte) []byte {
	if len(b) == 0 {
		return b
	}
	text := string(b)
	if redacted := RedactSecrets(text); redacted != text {
		return []byte(redacted)
	}
	return b
}
