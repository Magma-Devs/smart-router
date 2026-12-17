package common

import (
	"errors"
	"strings"

	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils"
)

// ProviderRequestIDHeader is minted by the router, independently of the caller's X-Request-Id.
const ProviderRequestIDHeader = "Router-Provider-Request-Id"

const maxUpstreamRequestIDBytes = 128

// UpstreamRequestID reads an upstream's response identifier, with X-Request-Id taking
// precedence over Request-Id. It does not guess an ID from a trace, node name or URL.
// Conflicting duplicate values and values unsuitable for both a header and a log are omitted.
func UpstreamRequestID(metadata []pairingtypes.Metadata) string {
	for _, name := range []string{"x-request-id", "request-id"} {
		var id string
		for _, item := range metadata {
			if !strings.EqualFold(item.Name, name) {
				continue
			}
			value := cleanUpstreamRequestID(item.Value)
			if value == "" || (id != "" && id != value) {
				return ""
			}
			id = value
		}
		if id != "" {
			return id
		}
	}
	return ""
}

// UpstreamRequestIDFromHeaders checks all values before the ordinary reply filter
// reduces a header to its first value. A gRPC trailer is eligible only if the
// response headers contain neither ID field.
func UpstreamRequestIDFromHeaders(headerSets ...map[string][]string) string {
	for _, headers := range headerSets {
		var values []pairingtypes.Metadata
		for name, entries := range headers {
			if !strings.EqualFold(name, "x-request-id") && !strings.EqualFold(name, "request-id") {
				continue
			}
			for _, value := range entries {
				values = append(values, pairingtypes.Metadata{Name: name, Value: value})
			}
		}
		if len(values) != 0 {
			return UpstreamRequestID(values)
		}
	}
	return ""
}

// WithoutUpstreamRequestIDs drops per-attempt identifiers from a cached reply,
// including an old entry whose chain spec explicitly allowed a raw response ID.
func WithoutUpstreamRequestIDs(metadata []pairingtypes.Metadata) []pairingtypes.Metadata {
	isID := func(name string) bool {
		return strings.EqualFold(name, "x-request-id") || strings.EqualFold(name, "request-id") || strings.EqualFold(name, ProviderRequestIDHeader)
	}
	for i, item := range metadata {
		if !isID(item.Name) {
			continue
		}
		kept := append([]pairingtypes.Metadata(nil), metadata[:i]...)
		for _, rest := range metadata[i+1:] {
			if !isID(rest.Name) {
				kept = append(kept, rest)
			}
		}
		return kept
	}
	return metadata
}

func cleanUpstreamRequestID(value string) string {
	if len(value) == 0 || len(value) > maxUpstreamRequestIDBytes {
		return ""
	}
	for i := range value {
		c := value[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == ':') {
			return ""
		}
	}
	if utils.RedactSecrets(value) != value {
		return ""
	}
	return value
}

type upstreamRequestIDError struct {
	error
	id string
}

func (e *upstreamRequestIDError) Unwrap() error             { return e.error }
func (e *upstreamRequestIDError) UpstreamRequestID() string { return e.id }

// WithUpstreamRequestID preserves the originating error's text, identity and classification.
func WithUpstreamRequestID(err error, id string) error {
	if err == nil {
		return nil
	}
	id = cleanUpstreamRequestID(id)
	if id == "" || UpstreamRequestIDFromError(err) != "" {
		return err
	}
	return &upstreamRequestIDError{error: err, id: id}
}

func UpstreamRequestIDFromError(err error) string {
	var carrier interface{ UpstreamRequestID() string }
	if errors.As(err, &carrier) {
		return cleanUpstreamRequestID(carrier.UpstreamRequestID())
	}
	return ""
}
