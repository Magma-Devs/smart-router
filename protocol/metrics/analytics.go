package metrics

import (
	"time"
)

// A push on an open subscription is emitted as its own usage event under this method, charged at
// the flat delivery CU. It is not a request the client made, so the per-customer request counters
// skip it (SetRelayMetrics); the subscribe request itself is counted under its real method.
const (
	SubscriptionDeliveryMethod           = "subscription_delivery"
	DefaultSubscriptionDeliveryCU uint64 = 10
)

// RequestOutcome is how a client request counts toward the success rate (Part I R-D, R-F and R-0.3;
// MAG-5250), on every interface: a success or a failure inside the rate, or a caller's error, which
// is its own number outside it.
type RequestOutcome string

const (
	// RequestOutcomeSuccess: an answer (C1), a null or empty one included, or a forwarded not-found
	// reply (RelayMetrics.NotFound).
	RequestOutcomeSuccess RequestOutcome = "success"
	// RequestOutcomeFailure: the router's own error reply, a write whose outcome is unknown, or a
	// final provider fault, throttle, refusal of the router, unknown reply or "cannot serve here"
	// (RelayMetrics.FailureReason says which).
	RequestOutcomeFailure RequestOutcome = "failure"
	// RequestOutcomeCallerError: the caller's mistake (C2), a request the router refused included. A
	// caller's error never counts against a provider or the router (Part I R-0.3).
	RequestOutcomeCallerError RequestOutcome = "caller_error"
)

// The reasons a failure is counted under (RelayMetrics.FailureReason), the reason label of
// smartrouter_customer_requests_failed_total.
const (
	// The router's own replies: no provider can serve the request, none answered, the pinned one
	// cannot be asked, or the router itself failed.
	FailureReasonNoProviders         = "no_providers"
	FailureReasonNoProviderAnswer    = "no_provider_answer"
	FailureReasonProviderUnavailable = "provider_unavailable"
	FailureReasonRouterFault         = "router_fault"
	// FailureReasonOutcomeUnknown: a write that may have run, answered with the router's
	// OUTCOME_UNKNOWN.
	FailureReasonOutcomeUnknown = "outcome_unknown"
	// The reply the client got, by its class: a provider fault (C5), a throttle (C4), a provider
	// refusing the router (C6), "cannot serve here" (C3 other than a not-found row: pruned, behind,
	// method off) and an error no rule recognises (Part I R-G).
	FailureReasonProviderFault = "provider_fault"
	FailureReasonThrottled     = "throttled"
	FailureReasonRefusesUs     = "refuses_us"
	FailureReasonCannotServe   = "cannot_serve"
	FailureReasonUnknown       = "unknown"
	// FailureReasonUnclassified: a failed request the router did not classify, a failed subscribe
	// today (the subscription chapter is not built).
	FailureReasonUnclassified = "unclassified"
)

// UnparsedRequestMethod is the method label of a request the router refused before it could read
// its method (a body that is not JSON, an empty batch, a batch over the limit): it is counted as the
// caller's error under this name.
const UnparsedRequestMethod = "unparsed"

type RelayMetrics struct {
	ProjectHash string
	Timestamp   time.Time
	ChainID     string
	APIType     string
	Latency     int64
	// Success is whether the router returned a reply without an error. The usage events carry it as
	// before; the success rate reads Outcome instead.
	Success bool
	// Outcome, FailureReason and NotFound are how the request counts toward the success rate, set by
	// the router once the request ends (MAG-5250). An empty Outcome is read from the error alone.
	Outcome             RequestOutcome
	FailureReason       string
	NotFound            bool
	ComputeUnits        uint64
	Origin              string
	ApiMethod           string
	ProcessingTimestamp time.Time
	// Request classification fields — populated at relay call sites
	ProviderAddress string
	CacheHit        bool // true only when the response was served from the cache
	IsWrite         bool // stateful != 0; false means read
	IsArchive       bool
	IsDebugTrace    bool
	IsBatch         bool
	// Incident tracking fields — set during relay processing
	HedgeCount uint64 // number of hedge relays sent by the batch ticker for this request
}

// requestOutcome is how the request counts toward the success rate: the router's Outcome when it set
// one, else, from err alone, a success or an unclassified failure.
func (rm *RelayMetrics) requestOutcome(err error) (outcome RequestOutcome, reason string, notFound bool) {
	switch {
	case rm.Outcome == RequestOutcomeFailure:
		reason = rm.FailureReason
		if reason == "" {
			reason = FailureReasonUnclassified
		}
		return RequestOutcomeFailure, reason, false
	case rm.Outcome != "":
		return rm.Outcome, "", rm.Outcome == RequestOutcomeSuccess && rm.NotFound
	case err == nil:
		return RequestOutcomeSuccess, "", false
	default:
		return RequestOutcomeFailure, FailureReasonUnclassified, false
	}
}

func NewRelayAnalytics(projectHash, chainId, apiType string) *RelayMetrics {
	return &RelayMetrics{
		Timestamp:   time.Now(),
		ProjectHash: projectHash,
		ChainID:     chainId,
		APIType:     apiType,
	}
}

func (rm *RelayMetrics) SetProcessingTimestampBeforeRelay(timestamp time.Time) {
	if rm == nil {
		return
	}
	rm.ProcessingTimestamp = timestamp
}

func (rm *RelayMetrics) SetProcessingTimestampAfterRelay(timestamp time.Time) {
	if rm == nil {
		return
	}
	rm.ProcessingTimestamp = timestamp
}

// RelayUsageEvent is the wire format for raw per-relay usage events emitted as
// OTel logs (body="relay_usage") to the host-local collector. One event per
// relay, no consumer-side aggregation — the destination rolls up by
// (timestamp, project, chain, ...) at query time. JSON tags are kept short to
// minimize payload size at scale.
type RelayUsageEvent struct {
	TimestampNs     int64  `json:"ts"`
	ProjectHash     string `json:"project"`
	ChainID         string `json:"chain"`
	APIInterface    string `json:"api_interface"`
	APIMethod       string `json:"api_method,omitempty"`
	ComputeUnits    uint64 `json:"cu"`
	LatencyMs       int64  `json:"latency_ms"`
	Success         bool   `json:"success"`
	CacheHit        bool   `json:"cache_hit,omitempty"`
	IsWrite         bool   `json:"is_write,omitempty"`
	IsArchive       bool   `json:"is_archive,omitempty"`
	IsBatch         bool   `json:"is_batch,omitempty"`
	IsDebugTrace    bool   `json:"is_debug_trace,omitempty"`
	HedgeCount      uint64 `json:"hedge_count,omitempty"`
	ProviderAddress string `json:"provider,omitempty"`
	Origin          string `json:"origin,omitempty"`
}

func NewRelayUsageEvent(rm *RelayMetrics) RelayUsageEvent {
	return RelayUsageEvent{
		TimestampNs:     rm.Timestamp.UnixNano(),
		ProjectHash:     rm.ProjectHash,
		ChainID:         rm.ChainID,
		APIInterface:    rm.APIType,
		APIMethod:       rm.ApiMethod,
		ComputeUnits:    rm.ComputeUnits,
		LatencyMs:       rm.Latency,
		Success:         rm.Success,
		CacheHit:        rm.CacheHit,
		IsWrite:         rm.IsWrite,
		IsArchive:       rm.IsArchive,
		IsBatch:         rm.IsBatch,
		IsDebugTrace:    rm.IsDebugTrace,
		HedgeCount:      rm.HedgeCount,
		ProviderAddress: rm.ProviderAddress,
		Origin:          rm.Origin,
	}
}
