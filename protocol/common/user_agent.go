package common

import (
	"net/http"

	"github.com/magma-Devs/smart-router/version"
)

// userAgentHeader is the User-Agent header's canonical name, the key an http.Header holds it under.
const userAgentHeader = "User-Agent"

// DefaultUserAgent is the User-Agent the router sends a node, on every transport, when the node url
// configures none: the router's name and version. Without one a request carries the client library's
// own, and some public endpoints refuse Go's (Filfox's Filecoin RPC answers 403 to
// Go-http-client/1.1), which reads as the node refusing the router's credentials (MAG-6401).
//
// A url replaces it with a User-Agent among its auth-headers.
func DefaultUserAgent() string {
	return "smart-router/" + version.Version
}

// SetDefaultUserAgent gives header the router's User-Agent (DefaultUserAgent) unless it has one. An
// empty one counts: Go's http client then sends none, as the operator who configured it asked. Call it
// once the url's auth-headers and the request's own headers are set.
func SetDefaultUserAgent(header http.Header) {
	if _, set := header[userAgentHeader]; !set {
		header.Set(userAgentHeader, DefaultUserAgent())
	}
}
