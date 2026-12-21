package common

import (
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestJoinURLPath(t *testing.T) {
	tests := []struct {
		name        string
		base        string
		path        string
		wantURL     string
		wantErr     bool
		description string
	}{
		{
			name:        "absolute path preserves base path (gateway)",
			base:        "https://gateway.example.com:443/gateway/cosmoshub/rest/YOUR_GATEWAY_KEY",
			path:        "/cosmos/bank/v1beta1/balances/cosmos1ax3pa3eg0k5wnmuj8v3k2yd87a4ka5g9ymwdu3",
			wantURL:     "https://gateway.example.com:443/gateway/cosmoshub/rest/YOUR_GATEWAY_KEY/cosmos/bank/v1beta1/balances/cosmos1ax3pa3eg0k5wnmuj8v3k2yd87a4ka5g9ymwdu3",
			wantErr:     false,
			description: "base path must not be replaced by ResolveReference",
		},
		{
			name:        "base with no path and absolute path",
			base:        "https://api.celestia.pops.one",
			path:        "/cosmos/bank/v1beta1/balances/someaddr",
			wantURL:     "https://api.celestia.pops.one/cosmos/bank/v1beta1/balances/someaddr",
			wantErr:     false,
			description: "host-only base gets request path appended",
		},
		{
			name:        "base with trailing slash",
			base:        "https://example.com/api/",
			path:        "/v1/query",
			wantURL:     "https://example.com/api/v1/query",
			wantErr:     false,
			description: "single slash between base path and request path",
		},
		{
			name:        "path with query string",
			base:        "https://gateway.example.com/rest/key",
			path:        "/cosmos/bank/v1beta1/balances/addr?height=100",
			wantURL:     "https://gateway.example.com/rest/key/cosmos/bank/v1beta1/balances/addr?height=100",
			wantErr:     false,
			description: "query string preserved",
		},
		{
			name:        "relative path is a path under the base path",
			base:        "https://example.com/base/",
			path:        "sub/foo",
			wantURL:     "https://example.com/base/sub/foo",
			wantErr:     false,
			description: "a path with no leading slash goes under the base path like one with",
		},
		{
			name:        "relative path never replaces the base path's last segment",
			base:        "https://example.com/base",
			path:        "sub/foo",
			wantURL:     "https://example.com/base/sub/foo",
			description: "ResolveReference would resolve it to /sub/foo and drop /base (the gateway key)",
		},
		{
			name:        "relative path with dot segments stays under the base path",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "../../admin",
			wantURL:     "https://node.vendor.example/gateway/KEY/admin",
			description: "resolved against the base path the dot segments would climb it",
		},
		{
			name:        "network-path reference stays a path on the configured host (MAG-3970)",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "//other.example",
			wantURL:     "https://node.vendor.example/gateway/KEY//other.example",
			description: "a leading // must not replace the host",
		},
		{
			name:        "network-path reference with a query stays on the configured host",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "//other.example?x=1",
			wantURL:     "https://node.vendor.example/gateway/KEY//other.example?x=1",
			description: "the query is kept, the host is not taken from the path",
		},
		{
			name:        "network-path reference with a port stays on the configured host",
			base:        "http://127.0.0.1:9101",
			path:        "//127.0.0.1:9200",
			wantURL:     "http://127.0.0.1:9101//127.0.0.1:9200",
			description: "host and port are the operator's",
		},
		{
			name:        "network-path reference with an IPv6 host stays on the configured host",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "//[::1]:9200",
			wantURL:     "https://node.vendor.example/gateway/KEY//%5B::1%5D:9200",
			description: "the brackets are path characters here, so String() escapes them",
		},
		{
			name:        "absolute URL as a path stays on the configured host",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "http://other.example",
			wantURL:     "https://node.vendor.example/gateway/KEY/http://other.example",
			description: "a scheme in the path must not change scheme or host, nor drop the base path",
		},
		{
			name:        "network-path reference with a path keeps the whole path",
			base:        "http://127.0.0.1:9101",
			path:        "//127.0.0.1:9200/x",
			wantURL:     "http://127.0.0.1:9101//127.0.0.1:9200/x",
			description: "the authority is part of the path; nothing is dropped before the node sees it",
		},
		{
			name:        "absolute URL with a path keeps the whole path",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "http://other.example/x",
			wantURL:     "https://node.vendor.example/gateway/KEY/http://other.example/x",
			description: "the scheme and authority are part of the path; nothing is dropped from either side",
		},
		{
			name:        "userinfo in the path is not taken as credentials for another host",
			base:        "https://node.vendor.example",
			path:        "//user:pass@other.example",
			wantURL:     "https://node.vendor.example//user:pass@other.example",
			description: "no host, no userinfo from the path",
		},
		{
			name:        "empty userinfo in the path is not taken as credentials for another host",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "//@other.example",
			wantURL:     "https://node.vendor.example/gateway/KEY//@other.example",
			description: "an empty userinfo still parses as an authority; it must stay a path",
		},
		{
			name:        "dot segments stay under the base path (MAG-5699)",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "/../../admin?x=1",
			wantURL:     "https://node.vendor.example/gateway/KEY/admin?x=1",
			description: "the path is resolved first, so the node gets a path under the base path",
		},
		{
			name:        "percent-encoded dot segments stay under the base path",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "/%2e%2e/%2E%2E/admin",
			wantURL:     "https://node.vendor.example/gateway/KEY/admin",
			description: "the path is decoded before the join, so an encoded dot segment is a dot segment",
		},
		{
			name:        "dot segments inside the path are resolved in place",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "/cosmos/../cosmos/bank/./v1beta1/params",
			wantURL:     "https://node.vendor.example/gateway/KEY/cosmos/bank/v1beta1/params",
			description: "only the dot segments change",
		},
		{
			name:        "a trailing dot segment keeps the trailing slash",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "/cosmos/bank/..",
			wantURL:     "https://node.vendor.example/gateway/KEY/cosmos/",
			description: "RFC 3986 resolution: /cosmos/bank/.. is /cosmos/",
		},
		{
			name:        "dot segments to the root are the root path",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "/cosmos/..",
			wantURL:     "https://node.vendor.example/gateway/KEY/",
			description: "a path that resolves to / is the root path, the base path with one trailing slash, as / is",
		},
		{
			name:        "empty segments and a trailing slash stay",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "/v2//info/",
			wantURL:     "https://node.vendor.example/gateway/KEY/v2//info/",
			description: "only dot segments are resolved; a spec can name an api with a trailing slash",
		},
		{
			name:        "dot segments after an authority stay under the base path",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "//other.example/../../../admin",
			wantURL:     "https://node.vendor.example/gateway/KEY/admin",
			description: "the authority is path text, and the dot segments after it are resolved like any",
		},
		{
			name:        "the base URL's query stays and the path's query follows it",
			base:        "https://gateway.example/v1?network=mainnet",
			path:        "/x?height=5",
			wantURL:     "https://gateway.example/v1/x?network=mainnet&height=5",
			description: "a node url can carry its key or its network in the query; the path's query must not replace it",
		},
		{
			name:        "the base URL's query stays when the path has none",
			base:        "https://gateway.example/v1?network=mainnet",
			path:        "/x",
			wantURL:     "https://gateway.example/v1/x?network=mainnet",
			description: "no query to append",
		},
		{
			name:        "a pair the base URL's query sets is left out of the path's query (MAG-5699)",
			base:        "https://gateway.example/v1?network=mainnet",
			path:        "/x?network=testnet&height=5",
			wantURL:     "https://gateway.example/v1/x?network=mainnet&height=5",
			description: "the base URL's parameters go as configured, first and only",
		},
		{
			name:        "a pair's name compares unescaped and lowercased",
			base:        "https://gateway.example/v1?network=mainnet",
			path:        "/x?Network=testnet&net%77ork=testnet&height=5",
			wantURL:     "https://gateway.example/v1/x?network=mainnet&height=5",
			description: "a server that reads names case-insensitively, or decoded, reads the same name",
		},
		{
			name:        "a pair ends at ; too, and the separators it keeps stay as they were",
			base:        "https://gateway.example/v1?network=mainnet",
			path:        "/x?a=1;network=testnet;b=2",
			wantURL:     "https://gateway.example/v1/x?network=mainnet&a=1;b=2",
			description: "some servers split on ; as well as &",
		},
		{
			name:        "a pair whose base name the base URL's query sets is left out (MAG-5699)",
			base:        "https://gateway.example/v1?network=mainnet",
			path:        "/x?network[]=testnet&network.id=testnet&Network%5B0%5D=testnet&height=5",
			wantURL:     "https://gateway.example/v1/x?network=mainnet&height=5",
			description: "a server that reads nested or array parameters reads each of them as network",
		},
		{
			name:        "a + in a name is a space, as a query decoder reads it",
			base:        "https://gateway.example/v1?net+work=mainnet",
			path:        "/x?net%20work=testnet&height=5",
			wantURL:     "https://gateway.example/v1/x?net+work=mainnet&height=5",
			description: "net+work and net%20work are one name",
		},
		{
			name:        "a name with a % that starts no escape is read decoded up to it",
			base:        "https://gateway.example/v1?network=mainnet",
			path:        "/x?network%5B0%5D%zz=testnet&net%zz=2&height=5",
			wantURL:     "https://gateway.example/v1/x?network=mainnet&net%zz=2&height=5",
			description: "network%5B0%5D%zz is network[0]%zz, as a lenient decoder reads it; net%zz sets no reserved name",
		},
		{
			name:        "a dotted name whose base the base URL's query does not set stays",
			base:        "https://gateway.example/v1?network=mainnet",
			path:        "/cosmos/bank/v1beta1/supply?pagination.limit=10&pagination.key=AA%3D%3D&networks=2&net[]=3",
			wantURL:     "https://gateway.example/v1/cosmos/bank/v1beta1/supply?network=mainnet&pagination.limit=10&pagination.key=AA%3D%3D&networks=2&net[]=3",
			description: "Cosmos pagination, and names that only start like the set one, go as the caller wrote them",
		},
		{
			name:        "a set name with a dot of its own is a base name too",
			base:        "https://gateway.example/v1?api.version=2",
			path:        "/x?api.version[]=3&api.versions=4&api.limit=5",
			wantURL:     "https://gateway.example/v1/x?api.version=2&api.versions=4&api.limit=5",
			description: "api.version[] is read as api.version; api is not set, so api.limit stays",
		},
		{
			name:        "a path query that only repeats the base URL's pairs adds nothing",
			base:        "https://gateway.example/v1?network=mainnet",
			path:        "/x?network=testnet",
			wantURL:     "https://gateway.example/v1/x?network=mainnet",
			description: "no dangling separator",
		},
		{
			name:        "a client's encoded slash is sent as the client wrote it (MAG-5259)",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "/cosmos/bank/v1beta1/supply/ibc%2F27394FB0?x=1",
			wantURL:     "https://node.vendor.example/gateway/KEY/cosmos/bank/v1beta1/supply/ibc%2F27394FB0?x=1",
			description: "rulebook Part V §2.2: the path is not decoded and encoded again, so the denom stays one segment",
		},
		{
			name:        "a client's lowercase encoded slash is sent as written",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "/a%2fb",
			wantURL:     "https://node.vendor.example/gateway/KEY/a%2fb",
			description: "the client's own spelling, not one the router chose",
		},
		{
			name:        "a client's other escapes are sent as written",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "/a%41b%20c/d",
			wantURL:     "https://node.vendor.example/gateway/KEY/a%41b%20c/d",
			description: "an escape the router would not have written stays as the client wrote it",
		},
		{
			name:        "a client path Go would not send as written is encoded afresh",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "/a%2Fb|c",
			wantURL:     "https://node.vendor.example/gateway/KEY/a/b%7Cc",
			description: "net/http encodes a path holding a character a request line may not carry, as it does every url it sends",
		},
		{
			name:        "an encoded slash that holds a dot segment is resolved as a slash",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "/x/..%2F..%2Fadmin",
			wantURL:     "https://node.vendor.example/gateway/KEY/admin",
			description: "decoded, the path has dot segments; resolved, it stays under the base path",
		},
		{
			name:        "an encoded slash beside an encoded dot-dot is resolved as a slash",
			base:        "https://node.vendor.example/gateway/KEY",
			path:        "/%2E%2E%2Fadmin%2Fx",
			wantURL:     "https://node.vendor.example/gateway/KEY/admin/x",
			description: "the same, every byte encoded",
		},
		{
			name:        "the node url's own encoded slash goes as configured (MAG-5259)",
			base:        "https://node.vendor.example/gateway/K%2FEY",
			path:        "/x",
			wantURL:     "https://node.vendor.example/gateway/K%2FEY/x",
			description: "the router never matches the node url's path against the spec; a key in it can hold an encoded slash",
		},
		{
			name:        "the node url's own encoded slash goes as configured under the root path",
			base:        "https://node.vendor.example/gateway/K%2FEY/",
			path:        "/",
			wantURL:     "https://node.vendor.example/gateway/K%2FEY/",
			description: "the base path with one trailing slash: its own literal slash is dropped and the root's put in its place",
		},
		{
			name:        "the node url's own encoded slash goes as configured with no request path",
			base:        "https://node.vendor.example/gateway/K%2FEY/",
			path:        "",
			wantURL:     "https://node.vendor.example/gateway/K%2FEY",
			description: "the base path itself, its trailing literal slash dropped as for any base path",
		},
		{
			name:        "the node url's trailing encoded slash is part of its last segment",
			base:        "https://node.vendor.example/gateway/KEY%2F",
			path:        "/x",
			wantURL:     "https://node.vendor.example/gateway/KEY%2F/x",
			description: "it is no separator, so it is not trimmed as the trailing slash is, and no escape is lost",
		},
		{
			name:        "the node url's trailing encoded slash stays under the root path",
			base:        "https://node.vendor.example/gateway/KEY%2F",
			path:        "/",
			wantURL:     "https://node.vendor.example/gateway/KEY%2F/",
			description: "the encoded slash is part of the last segment, and the root's slash follows it",
		},
		{
			name:        "the node url's trailing encoded slash stays with no request path",
			base:        "https://node.vendor.example/gateway/KEY%2F",
			path:        "",
			wantURL:     "https://node.vendor.example/gateway/KEY%2F",
			description: "the base path itself, as configured",
		},
		{
			name:        "the node url's trailing encoded slash and literal slash",
			base:        "https://node.vendor.example/gateway/KEY%2F/",
			path:        "/x",
			wantURL:     "https://node.vendor.example/gateway/KEY%2F/x",
			description: "only the literal slash is the trailing slash",
		},
		{
			name:        "the node url's own escapes stay beside a client's own",
			base:        "https://node.vendor.example/gateway/K%41Y%2F",
			path:        "/supply/ibc%2FX",
			wantURL:     "https://node.vendor.example/gateway/K%41Y%2F/supply/ibc%2FX",
			description: "the operator's path as configured, the client's as the client wrote it",
		},
		{
			name:        "the node url's own escapes stay beside a client path whose dot segments are resolved",
			base:        "https://node.vendor.example/gateway/K%41Y%2F",
			path:        "/x/../supply/ibc%2FX",
			wantURL:     "https://node.vendor.example/gateway/K%41Y%2F/supply/ibc/X",
			description: "the client's path goes decoded once the join resolves it, and the operator's as configured",
		},
		{
			name:        "the node url's escapes stay beside characters a request line carries as they are",
			base:        "https://node.vendor.example/gw/K%2FEY!(x)*[y]'",
			path:        "/x",
			wantURL:     "https://node.vendor.example/gw/K%2FEY!(x)*[y]'/x",
			description: "a valid encoding in Go's eyes: net/http sends the node url itself with the same path",
		},
		{
			name:        "a node url path net/http encodes afresh is encoded afresh: |",
			base:        "https://node.vendor.example/gw/K%2FEY|v1",
			path:        "/x",
			wantURL:     "https://node.vendor.example/gw/K/EY%7Cv1/x",
			description: "net/http sends the node url itself as /gw/K/EY%7Cv1 (EscapedPath), so the node is relayed on the path it was checked on",
		},
		{
			name:        "a node url path net/http encodes afresh is encoded afresh: braces, a caret and a space",
			base:        "https://node.vendor.example/gw/{K%2FEY}^ v",
			path:        "/x",
			wantURL:     "https://node.vendor.example/gw/%7BK/EY%7D%5E%20v/x",
			description: "as net/http sends the node url itself",
		},
		{
			name:        "a node url path net/http encodes afresh is encoded afresh: non-ASCII",
			base:        "https://node.vendor.example/gw/K%2F\u00c9",
			path:        "/x",
			wantURL:     "https://node.vendor.example/gw/K/%C3%89/x",
			description: "as net/http sends the node url itself",
		},
		{
			name:        "a trailing encoded slash net/http decodes is a trailing slash",
			base:        "https://node.vendor.example/gw/KEY|%2F",
			path:        "/x",
			wantURL:     "https://node.vendor.example/gw/KEY%7C/x",
			description: "net/http sends the node url itself as /gw/KEY%7C/, so it ends in a literal slash, dropped as any is",
		},
		{
			name:        "the root path is the base path with a trailing slash (MAG-6534)",
			base:        "https://gateway.example/gateway/xlm/rest/KEY",
			path:        "/",
			wantURL:     "https://gateway.example/gateway/xlm/rest/KEY/",
			description: "a gateway that serves a chain's root under its key answers .../KEY/ and not .../KEY",
		},
		{
			name:        "the root path under a base path with a trailing slash has one slash (MAG-6534)",
			base:        "https://gateway.example/gateway/xlm/rest/KEY/",
			path:        "/",
			wantURL:     "https://gateway.example/gateway/xlm/rest/KEY/",
			description: "the base path's trailing slash is dropped and the root's put in its place, never .../KEY//",
		},
		{
			name:        "an empty path adds nothing to the base path (MAG-6534)",
			base:        "https://gateway.example/gateway/xlm/rest/KEY",
			path:        "",
			wantURL:     "https://gateway.example/gateway/xlm/rest/KEY",
			description: "no path is not the root path",
		},
		{
			name:        "an empty path drops the base path's trailing slash (MAG-6534)",
			base:        "https://gateway.example/gateway/xlm/rest/KEY/",
			path:        "",
			wantURL:     "https://gateway.example/gateway/xlm/rest/KEY",
			description: "the base path without its trailing literal slash, as every request path is joined under",
		},
		{
			name:        "a path under the base path is unchanged beside the root path (MAG-6534)",
			base:        "https://gateway.example/gateway/xlm/rest/KEY",
			path:        "/fee_stats?x=1",
			wantURL:     "https://gateway.example/gateway/xlm/rest/KEY/fee_stats?x=1",
			description: "only the root path gains a slash",
		},
		{
			name:        "the root path goes before the base URL's query (MAG-6534)",
			base:        "https://gateway.example/gateway/xlm/rest/KEY?network=mainnet",
			path:        "/",
			wantURL:     "https://gateway.example/gateway/xlm/rest/KEY/?network=mainnet",
			description: "the slash ends the path, and the query follows the whole path",
		},
		{
			name:        "the root path with a query of its own goes before both queries (MAG-6534)",
			base:        "https://gateway.example/gateway/xlm/rest/KEY?network=mainnet",
			path:        "/?cursor=5&network=testnet",
			wantURL:     "https://gateway.example/gateway/xlm/rest/KEY/?network=mainnet&cursor=5",
			description: "the base URL's query first and as configured, then the path's",
		},
		{
			name:        "a query alone is an empty path (MAG-6534)",
			base:        "https://gateway.example/gateway/xlm/rest/KEY?network=mainnet",
			path:        "?cursor=5",
			wantURL:     "https://gateway.example/gateway/xlm/rest/KEY?network=mainnet&cursor=5",
			description: "no path before the query, so nothing is added to the base path",
		},
		{
			name:        "a fragment alone is an empty path (MAG-6534)",
			base:        "https://gateway.example/gateway/xlm/rest/KEY",
			path:        "#top",
			wantURL:     "https://gateway.example/gateway/xlm/rest/KEY",
			description: "no path before the fragment, which no request line carries",
		},
		{
			name:        "two slashes are the root path (MAG-6534)",
			base:        "https://gateway.example/gateway/xlm/rest/KEY",
			path:        "//",
			wantURL:     "https://gateway.example/gateway/xlm/rest/KEY/",
			description: "url.Parse reads an empty path in //, but the caller wrote a path",
		},
		{
			name:        "an encoded dot segment to the root is the root path (MAG-6534)",
			base:        "https://gateway.example/gateway/xlm/rest/KEY",
			path:        "/%2e",
			wantURL:     "https://gateway.example/gateway/xlm/rest/KEY/",
			description: "resolved to / before the join, so it is the root path",
		},
		{
			name:        "a lone dot is the root path (MAG-6534)",
			base:        "https://gateway.example/gateway/xlm/rest/KEY",
			path:        ".",
			wantURL:     "https://gateway.example/gateway/xlm/rest/KEY/",
			description: "a path, resolved to /",
		},
		{
			name:        "the root path of a base URL with no path adds nothing (MAG-6534)",
			base:        "https://horizon.example",
			path:        "/",
			wantURL:     "https://horizon.example",
			description: "net/http sends / for a URL with no path, so the request line is GET / either way",
		},
		{
			name:        "the root path of a base URL that is a host and a slash adds nothing (MAG-6534)",
			base:        "https://horizon.example/",
			path:        "/",
			wantURL:     "https://horizon.example",
			description: "the trailing slash is no path of its own",
		},
		{
			name:        "an empty path of a base URL with no path adds nothing (MAG-6534)",
			base:        "https://horizon.example?network=mainnet",
			path:        "",
			wantURL:     "https://horizon.example?network=mainnet",
			description: "the base URL as configured",
		},
		{
			name:        "the root path of a base URL with no path keeps the queries in order (MAG-6534)",
			base:        "https://horizon.example?network=mainnet",
			path:        "/?cursor=5",
			wantURL:     "https://horizon.example?network=mainnet&cursor=5",
			description: "no path added; the base URL's query, then the path's",
		},
		{
			name:        "invalid base URL",
			base:        "://invalid",
			path:        "/path",
			wantURL:     "",
			wantErr:     true,
			description: "invalid base returns error",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := JoinURLPath(tt.base, tt.path)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantURL, got, tt.description)
		})
	}
}

// TestNodeUrlRequestURL pins RequestURL: JoinURLPath on the node url, and the auth-query's names are
// reserved too, so AddAuthPath appends the operator's value as the only one (MAG-5699).
func TestNodeUrlRequestURL(t *testing.T) {
	nodeURL := &NodeUrl{
		Url:        "https://gateway.example/v1?network=mainnet",
		AuthConfig: AuthConfig{AuthQuery: "apikey=OPERATOR;tenant=ops"},
	}
	for _, tt := range []struct {
		name        string
		path        string
		wantURL     string
		wantSent    string
		description string
	}{
		{
			name:        "a path with a query of its own",
			path:        "/cosmos/bank/v1beta1/params?height=5",
			wantURL:     "https://gateway.example/v1/cosmos/bank/v1beta1/params?network=mainnet&height=5",
			wantSent:    "https://gateway.example/v1/cosmos/bank/v1beta1/params?network=mainnet&height=5&apikey=OPERATOR;tenant=ops",
			description: "the node url's query, the path's, then the auth-query",
		},
		{
			name:        "a pair the auth-query sets is left out",
			path:        "/cosmos/bank/v1beta1/params?apikey=THEIRS&Tenant=theirs&height=5",
			wantURL:     "https://gateway.example/v1/cosmos/bank/v1beta1/params?network=mainnet&height=5",
			wantSent:    "https://gateway.example/v1/cosmos/bank/v1beta1/params?network=mainnet&height=5&apikey=OPERATOR;tenant=ops",
			description: "the auth-query's value is the only one sent, so a server reads it first or last alike",
		},
		{
			name:        "a pair the node url's query sets is left out",
			path:        "/cosmos/bank/v1beta1/params?network=testnet",
			wantURL:     "https://gateway.example/v1/cosmos/bank/v1beta1/params?network=mainnet",
			wantSent:    "https://gateway.example/v1/cosmos/bank/v1beta1/params?network=mainnet&apikey=OPERATOR;tenant=ops",
			description: "as JoinURLPath leaves it out",
		},
		{
			name:        "the root path is the node url's path with a trailing slash (MAG-6534)",
			path:        "/",
			wantURL:     "https://gateway.example/v1/?network=mainnet",
			wantSent:    "https://gateway.example/v1/?network=mainnet&apikey=OPERATOR;tenant=ops",
			description: "the slash ends the path; the node url's query and the auth-query follow it",
		},
		{
			name:        "the root path with a query of its own (MAG-6534)",
			path:        "/?apikey=THEIRS&cursor=5",
			wantURL:     "https://gateway.example/v1/?network=mainnet&cursor=5",
			wantSent:    "https://gateway.example/v1/?network=mainnet&cursor=5&apikey=OPERATOR;tenant=ops",
			description: "the path's query after the node url's, without the auth-query's names",
		},
		{
			name:        "an empty path is the node url's path (MAG-6534)",
			path:        "",
			wantURL:     "https://gateway.example/v1?network=mainnet",
			wantSent:    "https://gateway.example/v1?network=mainnet&apikey=OPERATOR;tenant=ops",
			description: "no path is not the root path",
		},
		{
			name:        "a pair whose base name the auth-query sets is left out (MAG-5699)",
			path:        "/cosmos/bank/v1beta1/params?apikey[]=other&Tenant.id=other&height=5",
			wantURL:     "https://gateway.example/v1/cosmos/bank/v1beta1/params?network=mainnet&height=5",
			wantSent:    "https://gateway.example/v1/cosmos/bank/v1beta1/params?network=mainnet&height=5&apikey=OPERATOR;tenant=ops",
			description: "a server that reads nested or array parameters reads each of them as the auth-query's",
		},
		{
			name:        "a dotted name whose base the auth-query does not set stays",
			path:        "/cosmos/bank/v1beta1/supply?pagination.limit=10&pagination.reverse=true",
			wantURL:     "https://gateway.example/v1/cosmos/bank/v1beta1/supply?network=mainnet&pagination.limit=10&pagination.reverse=true",
			wantSent:    "https://gateway.example/v1/cosmos/bank/v1beta1/supply?network=mainnet&pagination.limit=10&pagination.reverse=true&apikey=OPERATOR;tenant=ops",
			description: "Cosmos pagination goes as the caller wrote it",
		},
		{
			name:        "dot segments stay under the node url's path",
			path:        "/../../admin?apikey=THEIRS",
			wantURL:     "https://gateway.example/v1/admin?network=mainnet",
			wantSent:    "https://gateway.example/v1/admin?network=mainnet&apikey=OPERATOR;tenant=ops",
			description: "as JoinURLPath resolves them",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := nodeURL.RequestURL(tt.path)
			require.NoError(t, err)
			assert.Equal(t, tt.wantURL, got, tt.description)
			assert.Equal(t, tt.wantSent, nodeURL.AuthConfig.AddAuthPath(got), "with the auth-query added as the sender adds it")
		})
	}

	t.Run("on the request line, a client's encoded slash is the client's and the node url's path is net/http's own (MAG-5259)", func(t *testing.T) {
		escaped := &NodeUrl{
			Url:        "https://gateway.example/v1/KEY%2F?network=mainnet",
			AuthConfig: AuthConfig{AuthQuery: "apikey=OPERATOR"},
		}
		got, err := escaped.RequestURL("/cosmos/bank/v1beta1/supply/ibc%2F27394FB0?network=testnet")
		require.NoError(t, err)
		sent, err := url.Parse(escaped.AuthConfig.AddAuthPath(got))
		require.NoError(t, err)
		assert.Equal(t, "gateway.example", sent.Host, "the host is the node url's")
		assert.Equal(t, "/v1/KEY%2F/cosmos/bank/v1beta1/supply/ibc%2F27394FB0?network=mainnet&apikey=OPERATOR", sent.RequestURI(),
			"the request line an HTTP client writes for the URL the sender builds")

		needsEscape := &NodeUrl{Url: "https://gateway.example/v1/K%2FEY|v1"}
		got, err = needsEscape.RequestURL("/status")
		require.NoError(t, err)
		sent, err = url.Parse(got)
		require.NoError(t, err)
		asItself, err := url.Parse(needsEscape.Url)
		require.NoError(t, err)
		assert.Equal(t, asItself.RequestURI()+"/status", sent.RequestURI(),
			"under the path net/http writes for the node url itself, which it encodes afresh")
		assert.Equal(t, "/v1/K/EY%7Cv1/status", sent.RequestURI())
	})

	t.Run("no auth-query reserves nothing", func(t *testing.T) {
		plain := &NodeUrl{Url: "https://gateway.example/v1"}
		got, err := plain.RequestURL("/x?apikey=THEIRS")
		require.NoError(t, err)
		assert.Equal(t, "https://gateway.example/v1/x?apikey=THEIRS", got)
	})

	t.Run("a nil node url is an error, not a panic", func(t *testing.T) {
		var none *NodeUrl
		_, err := none.RequestURL("/x")
		require.Error(t, err)
	})
}

// TestResolveDotSegments pins the parser's half of the join's dot-segment rule: a path with a dot
// segment comes back resolved as JoinURLPath resolves it, and any other path comes back as it is.
func TestResolveDotSegments(t *testing.T) {
	for path, want := range map[string]string{
		"":                       "",
		"/":                      "/",
		"/cosmos/tx/v1beta1/txs": "/cosmos/tx/v1beta1/txs",
		"/a//b/":                 "/a//b/",
		"/a.b/..c/.d.":           "/a.b/..c/.d.",
		"/a/./b":                 "/a/b",
		"/a/../../b":             "/b",
		"/a/b/..":                "/a/",
		"/..":                    "/",
		"a/../b":                 "/b",
	} {
		require.Equal(t, want, ResolveDotSegments(path), path)
		if want != path {
			joined, err := JoinURLPath("http://node/base", path)
			require.NoError(t, err)
			again, err := JoinURLPath("http://node/base", want)
			require.NoError(t, err)
			require.Equal(t, again, joined, "the node gets the same url for %q and for %q", path, want)
		}
	}
	// A ".." that climbs to the root before more slashes would leave "//x", which url.Parse reads as
	// host x: the leading slashes collapse to one, as the REST listener collapses a client's.
	for path, want := range map[string]string{
		"/..///x":   "/x",
		"/a/..//x":  "/x",
		"/./../a//": "/a//",
	} {
		require.Equal(t, want, ResolveDotSegments(path), path)
	}
}

// TestAmbiguousRequestPath pins which decoded request paths, as url.URL.Path holds them, the parsers
// refuse (MAG-5699): a segment with a backslash, or a segment that is not itself "." or ".." but holds
// one once its ";" parameters are dropped or once it is decoded one more time. A plain dot segment,
// which the join resolves, and every other path are read as they are.
func TestAmbiguousRequestPath(t *testing.T) {
	for _, path := range []string{
		"/a\\b",
		"/a/b\\",
		"/a/%5Cb",
		"/x/..;/y",
		"/x/.;v=1/y",
		"..;",
		"/x/%2e%2e/y",
		"/x/%2E/y",
		"/x/.%2e",
		"/x/..%2Fy",
		"/x/%2e%2e;v=1",
		"/x/%2e%2e;%/y",
		"/x/..%5C%/y",
		"/x/%5C%/y",
		"/x/%2e%2e%3B%/y",
		"/x/..\x00/y",
		"/x/.\x00v/y",
		"/x/%2e%2e%00",
	} {
		assert.True(t, AmbiguousRequestPath(path), "%q is refused", path)
	}
	for _, path := range []string{
		"",
		"/",
		"/cosmos/bank/v1beta1/balances/cosmos1ax3pa3eg0k5wnmuj8v3k2yd87a4ka5g9ymwdu3",
		"/x/../y",
		"/x/./y",
		"/..",
		"..",
		"/a.b/..c/.d./...",
		"/cosmos/bank/v1beta1/supply/ibc/27394FB0",
		"/cosmos/bank/v1beta1/supply/ibc%2F27394FB0",
		"/a;v=1/b",
		"/x/..a;/y",
		"/x/a;../y",
		"/100%/x",
		"/x/%2e%2e%zz/y",
		"/x/..a\x00/y",
		"/x/%41",
		"/v1/accounts/0x1/resource/0x1::coin::CoinStore<0x1::aptos_coin::AptosCoin>",
	} {
		assert.False(t, AmbiguousRequestPath(path), "%q is read as it is", path)
	}
}

// TestLenientUnescape pins the second decoding the path and query rules read with: each valid escape
// decoded, and a "%" that starts none kept as it is.
func TestLenientUnescape(t *testing.T) {
	for in, want := range map[string]string{
		"":              "",
		"plain":         "plain",
		"%2e%2e;%":      "..;%",
		"%2E":           ".",
		"a%41%4a%6A%7e": "aAJj~",
		"%5C%5c":        "\\\\",
		"%zz":           "%zz",
		"%2":            "%2",
		"%":             "%",
		"100%":          "100%",
		"%%41":          "%A",
		"%g1%1g":        "%g1%1g",
		"%00":           "\x00",
		"%FF":           "\xff",
	} {
		assert.Equal(t, want, lenientUnescape(in), "%q", in)
	}
}

// TestNodeURLEndsInPath pins when a node url declaring no internal path already serves one as it
// stands (MAG-5259): its path, as the request line carries it, ends in the internal path. The url's
// query and a trailing slash are not part of that path; text in the query is not a path.
func TestNodeURLEndsInPath(t *testing.T) {
	for _, tc := range []struct {
		name, nodeURL, internalPath string
		want                        bool
	}{
		{"the url's path ends in it", "https://ton.example/api/v2", "/v2", true},
		{"a key in the query after it", "https://ton.example/api/v2?api_key=KEY", "/v2", true},
		{"a trailing slash after it", "https://strk.example/rpc/v0_8/", "/rpc/v0_8", true},
		{"a trailing slash and a query after it", "https://strk.example/rpc/v0_8/?apikey=KEY", "/rpc/v0_8", true},
		{"a websocket url", "wss://strk.example/ws/rpc/v0_8?apikey=KEY", "/ws/rpc/v0_8", true},
		{"a path of more than one segment", "https://avax.example/ext/bc/C/rpc", "/C/rpc", true},
		{"a parent of the path", "https://ton.example/api", "/v2", false},
		{"a host alone", "https://ton.example", "/v2", false},
		{"a query that only spells the path", "https://ton.example/api?next=/v2", "/v2", false},
		{"a fragment that only spells the path", "https://ton.example/api#/v2", "/v2", false},
		{"an encoded slash is part of its segment, as the node reads it", "https://strk.example/rpc%2Fv0_8", "/rpc/v0_8", false},
		{"a key after the path", "https://strk.example/rpc/v0_10/KEY", "/rpc/v0_10", false},
		{"a gRPC host:port is compared as text", "grpc.example:9090/x", "/x", true},
		{"a gRPC host:port that does not end in it", "grpc.example:9090", "/x", false},
		{"two trailing slashes are not the one the request line drops", "https://strk.example/rpc/v0_8//", "/rpc/v0_8", false},
		{"a segment that only ends in the path's text", "https://ton.example/api/xv2", "/v2", false},
		{"the path's case counts", "https://avax.example/ext/bc/c/rpc", "/C/rpc", false},
		// A spec's collection label is no path: with no leading "/" there is no segment boundary.
		{"a label with no leading slash is no path", "https://ton.example/apiv2", "v2", false},
		{"a label the url's path spells", "https://strk.example/HTTP-ONLY", "HTTP-ONLY", false},
		{"a label beside a gRPC host:port", "grpc.example:9090/x", "x", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, NodeURLEndsInPath(tc.nodeURL, tc.internalPath))
		})
	}
}

// TestNodeURLWithInternalPath pins the url an internal path is served on when the node url declares
// none (MAG-5259): the path under the node url's own path with one slash, the node url's query after
// the whole path, and the request path then joined under it. Text appending put the path inside the
// query or after a trailing slash.
func TestNodeURLWithInternalPath(t *testing.T) {
	for _, tc := range []struct {
		name, nodeURL, internalPath, want string
	}{
		{"a bare host", "https://ton.example", "/api/v3", "https://ton.example/api/v3"},
		{"a url path", "https://ton.example/api", "/v3", "https://ton.example/api/v3"},
		{"a query stays on the url, after the path", "https://h.example/gw/KEY?network=mainnet", "/api/v3", "https://h.example/gw/KEY/api/v3?network=mainnet"},
		{"a trailing slash is one slash", "https://h.example/gw/KEY/", "/rpc/v0_8", "https://h.example/gw/KEY/rpc/v0_8"},
		{"a host with a trailing slash", "https://avax.example/", "/C/rpc", "https://avax.example/C/rpc"},
		{"a trailing slash and a query", "https://h.example/gw/KEY/?network=mainnet", "/ext/bc/C/rpc", "https://h.example/gw/KEY/ext/bc/C/rpc?network=mainnet"},
		{"the url's escapes as net/http sends them", "https://h.example/gw/KEY%2F", "/api/v3", "https://h.example/gw/KEY%2F/api/v3"},
		{"a websocket url", "wss://h.example/gw/KEY?network=mainnet", "/ws/rpc/v0_8", "wss://h.example/gw/KEY/ws/rpc/v0_8?network=mainnet"},
		{"a gRPC host:port has no path to join under", "grpc.example:9090", "/x", "grpc.example:9090/x"},
		{"a gRPC ip:port has no path to join under", "127.0.0.1:9090", "/x", "127.0.0.1:9090/x"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, NodeURLWithInternalPath(tc.nodeURL, tc.internalPath))
		})
	}

	t.Run("a request under the generated url keeps the path and the query apart", func(t *testing.T) {
		generated := NodeUrl{
			Url:        NodeURLWithInternalPath("https://h.example/gw/KEY?network=mainnet", "/api/v3"),
			AuthConfig: AuthConfig{AuthQuery: "apikey=OPERATOR"},
		}
		got, err := generated.RequestURL("/masterchainInfo")
		require.NoError(t, err)
		sent, err := url.Parse(generated.AuthConfig.AddAuthPath(got))
		require.NoError(t, err)
		assert.Equal(t, "/gw/KEY/api/v3/masterchainInfo?network=mainnet&apikey=OPERATOR", sent.RequestURI())
	})
}

// TestNodeURLForInternalPath pins the url an internal path is served on when the node url declares
// none and its path already ends in another of the spec's paths (MAG-6275): the path goes in that
// one's place, not under it. The paths are the real sets of TON, Starknet and Avalanche.
func TestNodeURLForInternalPath(t *testing.T) {
	ton := []string{"/v2", "/v3"}
	starknet := []string{"", "/rpc/pathfinder/v0.1", "/rpc/v0_10", "/rpc/v0_8", "/rpc/v0_9", "/ws/rpc/v0_10", "/ws/rpc/v0_8", "/ws/rpc/v0_9", "HTTP-ONLY", "WS-ONLY"}
	avalanche := []string{"", "/C/avax", "/C/rpc", "/P", "/X"}
	for _, tc := range []struct {
		name, nodeURL, internalPath string
		siblings                    []string
		want                        string
	}{
		{"TON v2 serves v3 beside it, its key kept", "https://toncenter.example/api/v2?api_key=KEY", "/v3", ton, "https://toncenter.example/api/v3?api_key=KEY"},
		{"TON v3 serves v2 beside it", "https://toncenter.example/api/v3", "/v2", ton, "https://toncenter.example/api/v2"},
		{"the url's own path is served as it stands", "https://toncenter.example/api/v2?api_key=KEY", "/v2", ton, "https://toncenter.example/api/v2?api_key=KEY"},
		{"the url's user and password stay", "https://user:p%40ss@toncenter.example/api/v2?api_key=KEY", "/v3", ton, "https://user:p%40ss@toncenter.example/api/v3?api_key=KEY"},
		{"Starknet v0_8 serves v0_9 beside it", "https://strk.example/rpc/v0_8", "/rpc/v0_9", starknet, "https://strk.example/rpc/v0_9"},
		{"Starknet v0_8 serves pathfinder beside it", "https://strk.example/rpc/v0_8", "/rpc/pathfinder/v0.1", starknet, "https://strk.example/rpc/pathfinder/v0.1"},
		{"a trailing slash after the path goes with it", "https://strk.example/rpc/v0_9/?apikey=KEY", "/rpc/v0_8", starknet, "https://strk.example/rpc/v0_8?apikey=KEY"},
		{"the longest path the url ends in is the one replaced", "wss://strk.example/ws/rpc/v0_8?apikey=KEY", "/ws/rpc/v0_9", starknet, "wss://strk.example/ws/rpc/v0_9?apikey=KEY"},
		{"a vendor prefix before the path stays", "https://vendor.example/starknet/mainnet/rpc/v0_8", "/rpc/v0_10", starknet, "https://vendor.example/starknet/mainnet/rpc/v0_10"},
		{"Avalanche C/rpc serves P beside it", "https://avax.example/ext/bc/C/rpc", "/P", avalanche, "https://avax.example/ext/bc/P"},
		{"Avalanche C/rpc serves C/avax beside it", "https://avax.example/ext/bc/C/rpc", "/C/avax", avalanche, "https://avax.example/ext/bc/C/avax"},
		{"Avalanche P serves C/rpc beside it", "https://avax.example/ext/bc/P", "/C/rpc", avalanche, "https://avax.example/ext/bc/C/rpc"},
		{"a url that ends in no path gets the path under it", "https://toncenter.example/api?api_key=KEY", "/v3", ton, "https://toncenter.example/api/v3?api_key=KEY"},
		{"a query that only spells a path is no path", "https://ton.example/api?next=/v2", "/v3", ton, "https://ton.example/api/v3?next=/v2"},
		{"a segment that only ends in a path's text is no path", "https://ton.example/api/xv2", "/v3", ton, "https://ton.example/api/xv2/v3"},
		{"a label is no path to replace", "https://strk.example/HTTP-ONLY", "/rpc/v0_9", starknet, "https://strk.example/HTTP-ONLY/rpc/v0_9"},
		{"with no siblings the path goes under the url", "https://ton.example/api/v2", "/v3", nil, "https://ton.example/api/v2/v3"},
		{"the url's other escapes stay as net/http sends them", "https://h.example/gw/KEY%2F/v2", "/v3", ton, "https://h.example/gw/KEY%2F/v3"},
		{"a gRPC host:port is cut as text", "grpc.example:9090/v2", "/v3", ton, "grpc.example:9090/v3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, NodeURLForInternalPath(tc.nodeURL, tc.internalPath, tc.siblings))
		})
	}
}
