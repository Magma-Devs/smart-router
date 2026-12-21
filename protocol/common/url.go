package common

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// UnixSocketPrefix marks a listen or dial address as a unix socket path ("unix:/tmp/x.sock").
const UnixSocketPrefix = "unix:"

// JoinURLPath joins a request's path, with its query, to a base URL. The path goes under the base
// URL's own path, so a base path like /gateway/cosmoshub/rest/KEY is kept, whatever the path holds:
//   - a leading "/" or none: either is a path under the base path;
//   - a scheme, host or userinfo ("//other.example", "http://other.example"): path text on the base
//     URL's host, which the join never changes (MAG-3970);
//   - "." and ".." segments, plain or percent-encoded: resolved against the path's own root before
//     the join, so "/../x" is "/x" under the base path and the node gets no dot segment (MAG-5699).
//
// The root path "/" is the base path with one trailing slash: ".../KEY" and ".../KEY/" with "/" are
// both ".../KEY/", and ".../KEY?network=mainnet" with "/" is ".../KEY/?network=mainnet". A gateway
// that serves a chain's root under its key can answer ".../KEY/" alone (MAG-6534). "//" and a path
// whose dot segments resolve to the root ("/x/..") are the root path too. An empty path, "" or a
// query alone ("?x=1"), adds nothing: ".../KEY/" with "" is ".../KEY", the base path without its
// trailing literal slash. A base URL with no path of its own gets none for either: net/http sends "/"
// for it.
//
// The query goes after the base URL's own query, which stays as configured: a pair whose name the
// base URL's query already sets is left out, and so is one whose name starts with such a name
// followed by "[" or "." (reservedQueryName, MAG-5699). The path goes as the caller wrote it: it is
// not decoded and encoded again, so an encoded slash ("%2F", either case) reaches the node as "%2F",
// inside its segment (rulebook Part V §2.2, MAG-5259). A path the join changes, one whose dot segments
// it resolves, goes decoded and encoded afresh. So does a path Go would not send as written (a
// character net/http escapes, such as "|"), as every url net/http sends is.
//
// The base URL's own path goes exactly as net/http sends the node url itself, the way the JSON-RPC
// sender, health and the provider checks send it (configuredBasePath): the router never matches it
// against the spec, and a node must be relayed on the path it was checked on. An encoded slash in it
// (a key, say) is part of its segment, not a separator, a trailing one included: ".../KEY%2F" with
// "/x" is ".../KEY%2F/x" (MAG-5259).
func JoinURLPath(base, path string) (string, error) {
	return joinURLPath(base, path, "")
}

// RequestURL is the URL a request for path, with its query, goes to on this node url: the path under
// the node url's own path and the query after the node url's own, as JoinURLPath joins them, and
// without the pairs the auth-query's names reserve (reservedQueryName). AddAuthPath adds the
// auth-query itself when the request is sent, so a node url's parameters go as configured whatever
// the request's query repeats (MAG-5699).
func (nu *NodeUrl) RequestURL(path string) (string, error) {
	if nu == nil {
		return "", errors.New("no node url")
	}
	return joinURLPath(nu.Url, path, nu.AuthConfig.AuthQuery)
}

// joinURLPath is JoinURLPath with reservedQuery, a raw query whose names the path's query may not
// set either.
func joinURLPath(base, path, reservedQuery string) (string, error) {
	baseURL, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("invalid base URL: %w", err)
	}

	pathURL, err := url.Parse(path)
	if err != nil {
		return "", fmt.Errorf("invalid path: %w", err)
	}
	// The path is the client's; the scheme and host are the operator's. A path that parses with a
	// host — "//other.example" is a network-path reference, "http://other.example" an absolute URL —
	// would otherwise replace the configured node's host and carry its auth headers there (MAG-3970).
	// Read it as a path on the configured node instead; the node decides what it means.
	if pathURL.Scheme != "" || pathURL.Host != "" || pathURL.User != nil {
		rawPath, rawQuery, _ := strings.Cut(path, "?")
		unescaped, err := url.PathUnescape(rawPath)
		if err != nil {
			return "", fmt.Errorf("invalid path: %w", err)
		}
		pathURL = &url.URL{Path: unescaped, RawQuery: rawQuery}
	}

	// Every path is a path under the base path. Dot segments are resolved against the path's own
	// root, not the base path, so the result is a path under the base path whatever they say, and
	// the node gets none to resolve itself.
	relPath := resolveDotSegments("/" + strings.TrimPrefix(pathURL.Path, "/"))
	basePath, baseRawPath := configuredBasePath(baseURL)
	// The root path goes under the base path as "/" like any other; an empty path, and the root of a
	// base URL with no path, add nothing.
	if relPath == "/" && (basePath == "" || namesNoPath(path)) {
		baseURL.Path, baseURL.RawPath = basePath, baseRawPath
	} else {
		relRawPath, asWritten := pathAsWritten(pathURL, relPath)
		if !asWritten {
			relRawPath = (&url.URL{Path: relPath}).EscapedPath()
		}
		baseURL.Path = basePath + relPath
		baseURL.RawPath = baseRawPath + relRawPath
	}
	// String() sends RawPath, as it is a valid encoding of Path.

	// The base URL's query goes as configured and the path's after it, without the names the base
	// URL's query or the reserved query set.
	if query := withoutQueryNames(pathURL.RawQuery, queryNames(baseURL.RawQuery, reservedQuery)); query != "" {
		if baseURL.RawQuery == "" {
			baseURL.RawQuery = query
		} else {
			baseURL.RawQuery += URL_QUERY_PARAMETERS_SEPARATOR_OTHER_PARAMETERS + query
		}
	}
	return baseURL.String(), nil
}

// namesNoPath reports whether path, a request path with its query, is empty before its query or
// fragment: "", "?x=1". url.Parse reads "//" with an empty path too, so the text decides: "//" is
// the root path.
func namesNoPath(path string) bool {
	return path == "" || path[0] == '?' || path[0] == '#'
}

// pathAsWritten is the request path as the caller wrote it, its escapes kept and one leading "/" put
// before it, when that is relPath, the path the join puts under the base path: when the join resolved
// no dot segment. EscapedPath is the caller's own encoding whenever Go reads it as a valid one.
func pathAsWritten(pathURL *url.URL, relPath string) (string, bool) {
	written := "/" + strings.TrimPrefix(pathURL.EscapedPath(), "/")
	if decoded, err := url.PathUnescape(written); err != nil || decoded != relPath {
		return "", false
	}
	return written, true
}

// HasEncodedSlash reports whether an escaped request path holds an encoded slash ("%2F", either case):
// a path a node may read with that slash inside its segment, as the router sends it (JoinURLPath).
func HasEncodedSlash(escapedPath string) bool {
	return strings.Contains(escapedPath, "%2F") || strings.Contains(escapedPath, "%2f")
}

// configuredBasePath is baseURL's path as the join puts the request path under it: the path net/http
// writes on the request line for the node url itself (EscapedPath: the configured escapes when Go
// reads them as a valid encoding, and otherwise the decoded path encoded afresh), and that path
// decoded, each without the trailing literal slash. A trailing "%2F" is no literal slash: it is part
// of the last segment, and stays.
func configuredBasePath(baseURL *url.URL) (path, rawPath string) {
	path, rawPath = baseURL.Path, baseURL.EscapedPath()
	if strings.HasSuffix(rawPath, "/") { // a literal "/" is a "/" in the decoded path too
		path, rawPath = strings.TrimSuffix(path, "/"), strings.TrimSuffix(rawPath, "/")
	}
	return path, rawPath
}

// NodeURLWithInternalPath is the url a node url serves a spec's internal path on, when the node url
// declares none: internalPath under the node url's own path, one slash between them, and the node
// url's query after the whole path, as JoinURLPath joins a request path. The relays' endpoint list
// and the chain router's per-path proxies both build it here, so a provider is relayed on the url it
// was checked on (MAG-5259). Appending the path as text put it inside a node url's query
// (".../KEY?network=mainnet/api/v3") or after its trailing slash (".../KEY//rpc/v0_8"). A node url
// with no host to put a path under (a gRPC host:port) gets internalPath appended as text, as before.
func NodeURLWithInternalPath(nodeURL, internalPath string) string {
	if parsed, err := url.Parse(nodeURL); err != nil || parsed.Host == "" {
		return nodeURL + internalPath
	}
	joined, err := JoinURLPath(nodeURL, internalPath)
	if err != nil {
		return nodeURL + internalPath
	}
	return joined
}

// NodeURLEndsInPath reports whether nodeURL already serves internalPath as it stands: its own path, as
// net/http writes it on the request line (configuredBasePath), ends in internalPath. The node url's
// query and a trailing literal slash are not part of that path, so ".../api/v2?api_key=KEY" and
// ".../api/v2/" end in "/v2" as ".../api/v2" does, and ".../api?next=/v2" does not (MAG-5259). Read
// as text, the first two were taken for a parent and NodeURLWithInternalPath asked for the path
// twice. A node url with no host (a gRPC host:port), which NodeURLWithInternalPath appends to as
// text, is compared as text. An internal path with no leading "/" (a spec's collection label, such
// as "HTTP-ONLY") is no path, and no url ends in it: the leading "/" is the segment boundary, so
// ".../apiv2" does not end in "/v2".
func NodeURLEndsInPath(nodeURL, internalPath string) bool {
	if !strings.HasPrefix(internalPath, "/") {
		return false
	}
	parsed, err := url.Parse(nodeURL)
	if err != nil || parsed.Host == "" {
		return strings.HasSuffix(nodeURL, internalPath)
	}
	_, sentPath := configuredBasePath(parsed)
	return strings.HasSuffix(sentPath, internalPath)
}

// NodeURLForInternalPath is the url a node url that declares no internal path serves internalPath on,
// given siblings, the spec's other internal paths:
//   - a url whose path already ends in internalPath serves it as it stands (NodeURLEndsInPath);
//   - a url whose path ends in a sibling serves internalPath in the sibling's place, the query kept:
//     ".../api/v2?api_key=KEY" serves "/v3" at ".../api/v3?api_key=KEY", ".../rpc/v0_8" serves
//     "/rpc/v0_9" at ".../rpc/v0_9", and ".../ext/bc/C/rpc" serves "/P" at ".../ext/bc/P" (MAG-6275).
//     The longest sibling the path ends in is the one replaced, so ".../ws/rpc/v0_8" swaps
//     "/ws/rpc/v0_8", not "/rpc/v0_8";
//   - any other url gets internalPath under its own path (NodeURLWithInternalPath).
//
// Appending under a sibling asked the vendor for ".../api/v2/v3", which no vendor serves, so the url
// failed its checks for that path and the provider never served it. The relays' endpoint list and
// the chain router both build the url here, so the two cannot drift apart.
func NodeURLForInternalPath(nodeURL, internalPath string, siblings []string) string {
	if NodeURLEndsInPath(nodeURL, internalPath) {
		return nodeURL
	}
	replaced := ""
	for _, sibling := range siblings {
		if sibling != internalPath && len(sibling) > len(replaced) && NodeURLEndsInPath(nodeURL, sibling) {
			replaced = sibling
		}
	}
	if replaced != "" {
		if base, ok := nodeURLWithoutPathSuffix(nodeURL, replaced); ok {
			return NodeURLWithInternalPath(base, internalPath)
		}
	}
	return NodeURLWithInternalPath(nodeURL, internalPath)
}

// nodeURLWithoutPathSuffix is nodeURL with suffix, a path its own path ends in (NodeURLEndsInPath),
// cut off the end of that path; a trailing literal slash after it goes too, and the query stays. A
// node url with no host (a gRPC host:port) is cut as text, as NodeURLEndsInPath compares it.
func nodeURLWithoutPathSuffix(nodeURL, suffix string) (string, bool) {
	parsed, err := url.Parse(nodeURL)
	if err != nil || parsed.Host == "" {
		return strings.TrimSuffix(nodeURL, suffix), strings.HasSuffix(nodeURL, suffix)
	}
	_, sentPath := configuredBasePath(parsed)
	if !strings.HasSuffix(sentPath, suffix) {
		return "", false
	}
	baseRawPath := strings.TrimSuffix(sentPath, suffix)
	basePath, err := url.PathUnescape(baseRawPath)
	if err != nil {
		return "", false
	}
	base := *parsed
	base.Path, base.RawPath = basePath, baseRawPath
	return base.String(), true
}

// CollapseLeadingSlashes is path with its leading slashes, however many, made one: "//x" and "x"
// are "/x". The REST listener and parser read a client's path with one leading slash.
func CollapseLeadingSlashes(path string) string {
	return "/" + strings.TrimLeft(path, "/")
}

// ResolveDotSegments is path, a decoded request path as url.URL.Path holds it, with its "." and ".."
// segments resolved as JoinURLPath resolves them before the join, so a parser reads the request
// off the path the node gets. A ".." that climbs to the root can leave the path starting with "//",
// which url.Parse reads as a host, so the leading slashes are collapsed to one, as the REST listener
// collapses a client's. A path with no dot segment is returned as it is.
func ResolveDotSegments(path string) string {
	for _, segment := range strings.Split(path, "/") {
		if segment == "." || segment == ".." {
			return CollapseLeadingSlashes(resolveDotSegments("/" + strings.TrimPrefix(path, "/")))
		}
	}
	return path
}

// resolveDotSegments is p, a path with a leading "/", with its "." and ".." segments resolved against
// p's own root the way a server resolves them (RFC 3986 section 5.2.4): "/a/./b" is "/a/b", "/a/../b"
// is "/b", and so is "/../b", since nothing climbs above the root. Every other segment stays, an
// empty one and a trailing "/" included: a spec can name an api with a trailing slash.
func resolveDotSegments(p string) string {
	return (&url.URL{Path: "/"}).ResolveReference(&url.URL{Path: p}).Path
}

// queryNames lists the parameter names the raw queries set, as queryName reads them. A pair ends at
// "&" or ";": some servers split on both.
func queryNames(rawQueries ...string) map[string]bool {
	names := map[string]bool{}
	for _, rawQuery := range rawQueries {
		for _, pair := range strings.FieldsFunc(rawQuery, isQuerySeparator) {
			names[queryName(pair)] = true
		}
	}
	return names
}

// queryName is a query pair's name, unescaped and lowercased, so a name a server reads the same way
// compares equal however it is spelled. Each valid escape is decoded and a "+" is a space, as
// url.QueryUnescape reads them; a "%" that starts no valid escape stays as it is, as a lenient
// decoder keeps it, so the rest of the name is still read decoded (lenientUnescape).
func queryName(pair string) string {
	name, _, _ := strings.Cut(pair, "=")
	return strings.ToLower(lenientUnescape(strings.ReplaceAll(name, "+", " ")))
}

// lenientUnescape is s with each valid percent-escape ("%" and two hex digits) decoded, and each "%"
// that starts no valid escape kept as it is: "%2e%2e;%" is "..;%". url.PathUnescape and
// url.QueryUnescape refuse the whole string at such a "%"; servers that decode leniently do not.
func lenientUnescape(s string) string {
	if !strings.Contains(s, "%") {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '%' && i+2 < len(s) && isHexDigit(s[i+1]) && isHexDigit(s[i+2]) {
			b.WriteByte(unhexDigit(s[i+1])<<4 | unhexDigit(s[i+2]))
			i += 2
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func isHexDigit(c byte) bool {
	return '0' <= c && c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F'
}

func unhexDigit(c byte) byte {
	switch {
	case c >= 'a':
		return c - 'a' + 10
	case c >= 'A':
		return c - 'A' + 10
	default:
		return c - '0'
	}
}

func isQuerySeparator(r rune) bool { return r == '&' || r == ';' }

// reservedQueryName reports whether name, a pair's name as queryName reads it, is in names, or a base
// of it is: the name up to one of its "[" or "." characters. Servers that read nested or array
// parameters read "key[]", "key[0]" and "key.sub" as the parameter "key", so a pair named that way is
// left out where "key" is (MAG-5699). A name with no base in names stays, a dotted one included:
// Cosmos's "pagination.limit" goes as the caller wrote it unless "pagination" is set.
func reservedQueryName(names map[string]bool, name string) bool {
	if names[name] {
		return true
	}
	for i := 1; i < len(name); i++ {
		if (name[i] == '[' || name[i] == '.') && names[name[:i]] {
			return true
		}
	}
	return false
}

// AmbiguousRequestPath reports whether path, a decoded request path as url.URL.Path holds it, has a
// segment the router refuses rather than relays (MAG-5699): one that holds a backslash, or that is
// not itself "." or ".." but holds a "." or ".." segment once it is cut at its first ";" or NUL
// ("..;x", "..\x00x"), or once it is decoded one more time (".%2e", "%2E", "..%2Fx"). The second
// decoding is lenient, as some servers' is: each valid escape is decoded and a "%" that starts none
// stays, so "%2e%2e;%" is "..;%" (lenientUnescape).
//
// A plain "." or ".." segment is not one: JoinURLPath resolves it, and the parsers read the resolved
// path (ResolveDotSegments).
func AmbiguousRequestPath(path string) bool {
	for _, segment := range strings.Split(path, "/") {
		if segment == "." || segment == ".." {
			continue
		}
		decoded := lenientUnescape(segment)
		if strings.ContainsRune(decoded, '\\') {
			return true
		}
		for _, part := range strings.Split(decoded, "/") {
			if i := strings.IndexAny(part, ";\x00"); i >= 0 {
				part = part[:i]
			}
			if part == "." || part == ".." {
				return true
			}
		}
	}
	return false
}

// withoutQueryNames is rawQuery without the pairs whose name is in names, as reservedQueryName reads
// it. The pairs it keeps, and the separator before each, stay as they were.
func withoutQueryNames(rawQuery string, names map[string]bool) string {
	if len(names) == 0 {
		return rawQuery
	}
	var kept strings.Builder
	wrote := false
	before := ""
	for {
		pair, after, rest, found := rawQuery, "", "", false
		if i := strings.IndexFunc(rawQuery, isQuerySeparator); i >= 0 {
			pair, after, rest, found = rawQuery[:i], rawQuery[i:i+1], rawQuery[i+1:], true
		}
		if pair == "" || !reservedQueryName(names, queryName(pair)) {
			if wrote {
				kept.WriteString(before)
			}
			kept.WriteString(pair)
			wrote = true
		}
		if !found {
			return kept.String()
		}
		rawQuery, before = rest, after
	}
}
