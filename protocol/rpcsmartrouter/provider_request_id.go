package rpcsmartrouter

import "github.com/magma-Devs/smart-router/protocol/common"

// Called as a defer after receiving headers, so a later parse/status failure keeps
// the identifier even when the sender returns no RelayResult. Header sets are ordered:
// gRPC response headers take precedence over trailers. No raw header map is retained.
func retainUpstreamRequestIDOnError(err *error, headerSets ...map[string][]string) {
	if *err == nil || common.UpstreamRequestIDFromError(*err) != "" {
		return
	}
	for _, headers := range headerSets {
		if id := common.UpstreamRequestIDFromHeaders(headers); id != "" {
			*err = common.WithUpstreamRequestID(*err, id)
			return
		}
	}
}
