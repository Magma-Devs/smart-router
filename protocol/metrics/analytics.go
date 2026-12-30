package metrics

import (
	"slices"
	"time"
)

// A push on an open subscription is emitted as its own usage event under this method, charged at
// the flat delivery CU. It is not a request the client made, so the per-customer request counters
// skip it (SetRelayMetrics); the subscribe request itself is counted under its real method.
const (
	SubscriptionDeliveryMethod           = "subscription_delivery"
	DefaultSubscriptionDeliveryCU uint64 = 10
)

// RequestOutcome is the outcome a client request is counted under on
// smartrouter_requests_outcome_total: the class of the reply the client got, from Part I R-D's closed
// list, the same on every interface (MAG-5250). No other value is allowed: a new one is a rulebook
// change, and SetRelayMetrics counts nothing under a value outside the list.
type RequestOutcome string

const (
	// Caller errors, each its own number outside the success rate and never a failure (Part I R-0.3):
	// a C2 reply whose reason is invalid, and one whose reason is over_limit.
	RequestOutcomeCallerError RequestOutcome = "caller_error"
	RequestOutcomeOverLimit   RequestOutcome = "over_limit"
	// RequestOutcomeAnswer is the success: a node's answer (C1), a null or empty one and a cache hit
	// included, and a forwarded not-found reply, which has no outcome of its own (not_found="true").
	RequestOutcomeAnswer RequestOutcome = "answer"
	// Failures, by the class of the node reply the client got: C3 other than a not-found row, C4, C5,
	// C6, and an error no row recognises.
	RequestOutcomeCannotServe   RequestOutcome = "cannot_serve"
	RequestOutcomeThrottled     RequestOutcome = "throttled"
	RequestOutcomeProviderFault RequestOutcome = "provider_fault"
	RequestOutcomeAccessRefused RequestOutcome = "access_refused"
	RequestOutcomeUnknown       RequestOutcome = "unknown"
	// The router's own replies, router:<code>. REQUEST_REFUSED and CLIENT_RATE_LIMITED refuse the
	// client's own request: they are reported on their own line beside caller_error, outside the
	// success rate. CLIENT_RATE_LIMITED is a WebSocket frame over its connection's rate limit, which
	// the client reads as JSON-RPC's 429 error (the router's reply code is reserved). The others are
	// failures.
	RequestOutcomeRequestRefused      RequestOutcome = "router:REQUEST_REFUSED"
	RequestOutcomeClientRateLimited   RequestOutcome = "router:CLIENT_RATE_LIMITED"
	RequestOutcomeNoProviders         RequestOutcome = "router:NO_PROVIDERS"
	RequestOutcomeNoProviderAnswer    RequestOutcome = "router:NO_PROVIDER_ANSWER"
	RequestOutcomeOutcomeUnknown      RequestOutcome = "router:OUTCOME_UNKNOWN"
	RequestOutcomeRouterFault         RequestOutcome = "router:ROUTER_FAULT"
	RequestOutcomeProviderUnavailable RequestOutcome = "router:PROVIDER_UNAVAILABLE"
)

// requestOutcomes is R-D's closed list.
var requestOutcomes = map[RequestOutcome]bool{
	RequestOutcomeCallerError: true, RequestOutcomeOverLimit: true, RequestOutcomeAnswer: true,
	RequestOutcomeCannotServe: true, RequestOutcomeThrottled: true, RequestOutcomeProviderFault: true,
	RequestOutcomeAccessRefused: true, RequestOutcomeUnknown: true,
	RequestOutcomeRequestRefused: true, RequestOutcomeClientRateLimited: true, RequestOutcomeNoProviders: true,
	RequestOutcomeNoProviderAnswer: true, RequestOutcomeOutcomeUnknown: true, RequestOutcomeRouterFault: true,
	RequestOutcomeProviderUnavailable: true,
}

// The write_outcome values of smartrouter_requests_outcome_total (Part I R-D, R-L): what the reply
// told the client about its write, from its Router-Write-Outcome header; none on a read and on a write
// whose node 2xx body was forwarded without one.
const (
	WriteOutcomeAccepted = "accepted"
	WriteOutcomeRejected = "rejected"
	WriteOutcomeNotSent  = "not_sent"
	WriteOutcomeUnknown  = "unknown"
	WriteOutcomeNone     = "none"
)

// WorstWriteOutcome is the write outcome a batch is counted under, from what the reply says of each
// of its requests, in any order: the worst of them (Part I R-D: "its write_outcome label carries the
// worst transaction outcome (unknown > rejected > not_sent > accepted)"). A request that states none
// ("-": a read, or a write whose node's own element went back as it came) is passed over, as a lone
// write that states none counts none. "" when no request states one.
func WorstWriteOutcome(outcomes []string) string {
	for _, worst := range []string{WriteOutcomeUnknown, WriteOutcomeRejected, WriteOutcomeNotSent, WriteOutcomeAccepted} {
		if slices.Contains(outcomes, worst) {
			return worst
		}
	}
	return ""
}

// UnparsedRequestMethod is the method label, on smartrouter_requests_outcome_total, of a request the
// router refused before it could read its method (a body that is not JSON, an empty batch, a batch
// over the limit), and of a gRPC call the listener's gate refused for a method the chain spec does
// not list (RelayMetrics.RefusedMethod).
const UnparsedRequestMethod = "unparsed"

// DefaultMethodRedacted is the method label, on smartrouter_requests_outcome_total, of an unlisted
// api a request named by URL (REST, Tendermint URI), withheld as relay_end.method withholds it: the
// path may carry a credential (Part I R-D).
const DefaultMethodRedacted = defaultMethodPrefix + "REDACTED"

type RelayMetrics struct {
	ProjectHash string
	Timestamp   time.Time
	ChainID     string
	APIType     string
	Latency     int64
	// Success is whether the router returned a reply without an error. The usage events and
	// smartrouter_customer_requests_total read it; smartrouter_requests_outcome_total reads Outcome.
	Success bool
	// Outcome and the fields after it are how the request is counted on
	// smartrouter_requests_outcome_total (Part I R-D, MAG-5250), set by the router once the request
	// ends. An empty Outcome is not counted there: a request the router did not classify (a
	// subscribe or unsubscribe, a cross-validated request), which Part I counts elsewhere.
	Outcome RequestOutcome
	// NotFound marks an answer that is a forwarded not-found reply.
	NotFound bool
	// Write marks a write; WriteOutcome is its Router-Write-Outcome, WriteOutcomeNone when the reply
	// carries none.
	Write        bool
	WriteOutcome string
	// ClientGone marks a request whose client hung up before the reply.
	ClientGone bool
	// MethodWithheld marks an unlisted api the request named by URL: its method label is
	// DefaultMethodRedacted.
	MethodWithheld bool
	// RefusedMethod is, for a request the router refused before it relayed it (ApiMethod empty), the
	// method it named when the chain spec lists it: a gRPC call the listener's gate refused, a request
	// for a method the spec switches off (on a batch, that element's), or a batch refused over HTTP
	// because it holds a subscription method. It is the request's method label on
	// smartrouter_requests_outcome_total in place of UnparsedRequestMethod. ApiMethod stays empty, so
	// the customer families count the request no more than before.
	RefusedMethod       string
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
