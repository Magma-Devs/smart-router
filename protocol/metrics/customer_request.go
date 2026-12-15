package metrics

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	gojson "github.com/goccy/go-json"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/rs/zerolog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// CustomerRequest is created exclusively by a client-facing listener. Internal
// relays have no such state, even when their method matches a customer's method.
// The context carries observations across selection goroutines; a terminal
// snapshot closes it, so detached losers cannot revise the customer's outcome.
type CustomerRequest struct {
	mu              sync.Mutex
	finished        bool
	relayObserved   bool
	guid, requestID string
	method          string
	reroutes        []CustomerReroute
	attempts        []CustomerAttempt
	result          CustomerResult
	terminal        CustomerTerminal
	terminalLog     func(CustomerTerminal)
}

type customerRequestKey struct{}

// DeferCustomerTerminalLog lets the existing relay event carry the listener's
// final snapshot. Internal relays have no lifecycle and are logged immediately.
func DeferCustomerTerminalLog(ctx context.Context, emit func(CustomerTerminal)) bool {
	state, _ := ctx.Value(customerRequestKey{}).(*CustomerRequest)
	if state == nil {
		return false
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.finished || state.terminalLog != nil {
		return true
	}
	state.terminalLog = emit
	return true
}

// ObserveCustomerError retains the existing relay event's registry classification
// for final failures that never produced a provider result.
func ObserveCustomerError(ctx context.Context, classified *common.RouterError) {
	state, _ := ctx.Value(customerRequestKey{}).(*CustomerRequest)
	if state == nil || classified == nil || classified == common.RouterErrorUnknown {
		return
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if !state.finished && (state.result.Error == nil || state.result.Error == common.RouterErrorUnknown) {
		state.result.Error = classified
	}
}

// ObserveCustomerMethod records the listener method even before the request can be parsed.
func ObserveCustomerMethod(ctx context.Context, method string) {
	state, _ := ctx.Value(customerRequestKey{}).(*CustomerRequest)
	if state == nil || method == "" {
		return
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if !state.finished {
		state.method = method
	}
}

// ObserveCustomerRelay records the final status and what was actually served.
func ObserveCustomerRelay(ctx context.Context, method string, result CustomerResult, attempts []CustomerAttempt) {
	state, _ := ctx.Value(customerRequestKey{}).(*CustomerRequest)
	if state == nil {
		return
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.finished {
		return
	}
	if method != "" {
		state.method = method
	}
	if state.result.Provider == "" {
		state.result.Provider = result.Provider
	}
	// The relay knows whether an upstream answer was actually served. Some
	// rejections and uncertain writes carry a synthetic reply for the listener.
	state.relayObserved = true
	state.result.HasReply = result.HasReply
	state.result.StatusCode = result.StatusCode
	state.result.WriteOutcomeUnknown = state.result.WriteOutcomeUnknown || result.WriteOutcomeUnknown
	if !result.HasReply {
		state.result.ReplySize = 0
	}
	if len(state.attempts) == 0 {
		state.attempts = append([]CustomerAttempt(nil), attempts...)
	}
}

type CustomerReroute struct {
	Provider     string   `json:"provider,omitempty"`
	Reason       string   `json:"reason"`
	Alternatives []string `json:"alternatives"`
}

type CustomerAttempt struct {
	Provider  string `json:"provider"`
	Outcome   string `json:"outcome"`
	ErrorName string `json:"error_name,omitempty"`
	Parallel  bool   `json:"parallel,omitempty"` // failure dispatched alongside or after the winner
}

// CustomerResult is supplied by the relay decision, before the listener emits.
// Error is an existing registry identity, never a caller-supplied metric label.
type CustomerResult struct {
	Provider, CacheTier, StopReason string
	NodeError                       bool
	Error                           *common.RouterError
	PartialBatch                    bool
	WriteOutcomeUnknown             bool
	StatusCode                      int
	HasReply                        bool
	ReplySize                       int
}

type CustomerTerminal struct {
	SchemaVersion int               `json:"schema_version"`
	Terminal      bool              `json:"terminal"`
	RequestKind   string            `json:"request_kind"`
	GUID          string            `json:"GUID"`
	RequestID     string            `json:"request_id,omitempty"`
	Chain         string            `json:"chain"`
	APIInterface  string            `json:"api_interface"`
	APIMethod     string            `json:"api_method"`
	StartedAtNs   int64             `json:"started_at_ns"`
	CompletedAtNs int64             `json:"completed_at_ns"`
	DurationMs    int64             `json:"duration_ms"`
	Outcome       string            `json:"outcome"`
	Recovery      string            `json:"recovery"`
	CacheHit      bool              `json:"cache_hit"`
	CacheTier     string            `json:"cache_tier"`
	Provider      string            `json:"provider,omitempty"`
	StopReason    string            `json:"stop_reason,omitempty"`
	StatusCode    int               `json:"status"`
	HasReply      bool              `json:"has_reply"`
	ReplySize     int               `json:"reply_size"`
	ErrorName     string            `json:"error_name"`
	ErrorCode     uint32            `json:"error_code"`
	ErrorCategory string            `json:"error_category,omitempty"`
	Retryable     bool              `json:"retryable"`
	ProviderFault bool              `json:"provider_fault"`
	PartialBatch  bool              `json:"partial_batch"`
	WriteOutcome  string            `json:"write_outcome,omitempty"`
	ErrorMessage  string            `json:"error_message,omitempty"`
	Attempts      []CustomerAttempt `json:"attempts,omitempty"`
	Reroutes      []CustomerReroute `json:"reroutes,omitempty"`
}

// The additive interface keeps existing metrics implementations and test doubles
// source-compatible. Legacy provider-attempt counters retain their semantics.
type CustomerMetricsRecorder interface {
	RecordCustomerReceived(chain, apiInterface string)
	RecordCustomerOutcome(CustomerTerminal)
}

func (rpccl *RPCConsumerLogs) BeginCustomerRequest(ctx context.Context, data *RelayMetrics) context.Context {
	if data == nil || data.Customer != nil {
		return ctx
	}
	guid, ok := utils.GetUniqueIdentifier(ctx)
	if !ok {
		guid = utils.GenerateUniqueIdentifier()
		ctx = utils.WithUniqueIdentifier(ctx, guid)
	}
	requestID, _ := utils.GetRequestId(ctx)
	data.RequestKind = "customer"
	data.Customer = &CustomerRequest{guid: strconv.FormatUint(guid, 10), requestID: strings.Clone(utils.EventCallerText(requestID, 128))}
	if recorder, ok := rpccl.consumerMetricsManager.(CustomerMetricsRecorder); ok {
		recorder.RecordCustomerReceived(data.ChainID, data.APIType)
	}
	return context.WithValue(ctx, customerRequestKey{}, data.Customer)
}

// MarkCustomerReroute records only a causal selection decision. Alternatives must
// be the providers actually selected after bypassing the intended provider/pool.
func MarkCustomerReroute(ctx context.Context, provider, reason string, alternatives []string) {
	state, _ := ctx.Value(customerRequestKey{}).(*CustomerRequest)
	if state == nil || len(alternatives) == 0 {
		return
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.finished {
		return
	}
	state.reroutes = append(state.reroutes, CustomerReroute{Provider: provider, Reason: reason, Alternatives: append([]string(nil), alternatives...)})
}

// ObserveCustomerProvider is used by subscription setup, which has no RelayResult. The
// provider is the configured name where the manager knows it, as relay_end writes it; a
// bare url is redacted before it becomes request evidence. It is never a metric label.
func ObserveCustomerProvider(ctx context.Context, provider string) {
	state, _ := ctx.Value(customerRequestKey{}).(*CustomerRequest)
	if state == nil {
		return
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if !state.finished {
		state.result.Provider = utils.RedactIfURL(provider)
	}
}

func (data *RelayMetrics) CaptureCustomerResult(result *common.RelayResult, stopReason string, attempts []CustomerAttempt, classified *common.RouterError, writeOutcomeUnknown bool) {
	if data == nil || data.Customer == nil {
		return
	}
	state := data.Customer
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.finished {
		return
	}
	state.attempts = append([]CustomerAttempt(nil), attempts...)
	state.result = CustomerResult{StopReason: stopReason, Error: classified, WriteOutcomeUnknown: writeOutcomeUnknown}
	if result != nil {
		state.result.StatusCode = result.StatusCode
		state.result.HasReply = result.Reply != nil
		if result.Reply != nil {
			state.result.ReplySize = len(result.Reply.Data)
		}
		state.result.Provider = result.GetProvider()
		state.result.CacheTier = result.CacheLookup.TierHeaderValue()
		state.result.NodeError = result.IsNodeError || result.CustomerError != nil
		if result.CustomerError != nil {
			state.result.Error = result.CustomerError
		}
	}
}

func customerError(err error, apiInterface string) *common.RouterError {
	if err == nil {
		return common.RouterErrorUnknown
	}
	var classified *common.RouterError
	if errors.As(err, &classified) && classified != nil {
		return classified
	}
	if errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
		return common.RouterErrorContextCanceled
	}
	if errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded {
		return common.RouterErrorContextDeadline
	}
	if grpcStatus, ok := status.FromError(err); ok {
		return common.ClassifyError(nil, common.ChainFamilyUnknown, common.TransportGRPC, int(grpcStatus.Code()), grpcStatus.Message())
	}
	var syntax *json.SyntaxError
	var fastSyntax *gojson.SyntaxError
	if errors.As(err, &syntax) || errors.As(err, &fastSyntax) {
		return common.RouterErrorUserParseError
	}
	// An error with no registry identity is classified by its text, the way an attempt's
	// transport error is: a connection fault first, then the registry's message patterns.
	return common.ClassifyError(common.DetectConnectionError(err), common.ChainFamilyUnknown, common.ApiInterfaceToTransport(apiInterface), 0, err.Error())
}

// ObserveCustomerReply reads only the winning reply. Batch reporting uses a
// stricter envelope definition (any failed item fails the envelope), independently
// of the retry policy's BatchNodeErrorOnAny setting. No routing flag is mutated.
func (data *RelayMetrics) ObserveCustomerReply(reply *common.RelayResult, batchError *common.RouterError, partial bool) {
	if data == nil || data.Customer == nil || reply == nil {
		return
	}
	state := data.Customer
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.finished {
		return
	}
	if !state.relayObserved {
		state.result.StatusCode = reply.StatusCode
		state.result.HasReply = reply.Reply != nil
	}
	if state.result.HasReply && reply.Reply != nil {
		state.result.ReplySize = len(reply.Reply.Data)
	}
	if provider := reply.GetProvider(); provider != "" {
		state.result.Provider = provider
	}
	state.result.CacheTier = reply.CacheLookup.TierHeaderValue()
	state.result.NodeError = reply.IsNodeError || reply.CustomerError != nil
	if reply.CustomerError != nil {
		state.result.Error = reply.CustomerError
	}
	if batchError != nil {
		state.result.NodeError = true
		if state.result.Error == nil {
			state.result.Error = batchError
		}
	}
	state.result.PartialBatch = partial
}

func (rpccl *RPCConsumerLogs) finishCustomer(data *RelayMetrics, err error) bool {
	state := data.Customer
	if state == nil {
		return true
	} // legacy/non-terminal usage (e.g. pushed notifications)
	state.mu.Lock()
	if state.finished {
		state.mu.Unlock()
		return false
	}
	result := state.result
	terminal := CustomerTerminal{SchemaVersion: CustomerRequestSchema, Terminal: true, RequestKind: "customer", GUID: state.guid, RequestID: state.requestID, Chain: data.ChainID, APIInterface: data.APIType, APIMethod: data.ApiMethod, StartedAtNs: data.Timestamp.UnixNano(), CompletedAtNs: time.Now().UnixNano(), Outcome: "success", Recovery: "none", CacheTier: result.CacheTier, Provider: result.Provider, StopReason: result.StopReason, ErrorName: "none", Attempts: state.attempts, Reroutes: state.reroutes}
	terminal.DurationMs = (terminal.CompletedAtNs - terminal.StartedAtNs) / int64(time.Millisecond)
	if state.method != "" {
		terminal.APIMethod = state.method
	}
	terminal.PartialBatch = result.PartialBatch
	terminal.StatusCode, terminal.HasReply, terminal.ReplySize = result.StatusCode, result.HasReply, result.ReplySize
	if result.WriteOutcomeUnknown {
		terminal.WriteOutcome = "unknown"
		result.Error = common.RouterErrorUnknown
	}
	if terminal.CacheTier == "" {
		terminal.CacheTier = common.CacheTierNone
	}
	terminal.CacheHit = terminal.CacheTier == common.CacheTierPrimary || terminal.CacheTier == common.CacheTierSecondary
	if terminal.CacheHit {
		terminal.Provider = "Cached"
	}
	if err != nil || result.NodeError || result.WriteOutcomeUnknown {
		terminal.Outcome = "failure"
		// Only the customer's cancellation is terminal here. Cancelled hedge losers
		// are observations and cannot turn a successful request into a cancellation.
		if errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
			terminal.Outcome = "cancelled"
		}
		classified := result.Error
		if classified == nil || terminal.Outcome == "cancelled" {
			classified = customerError(err, data.APIType)
		}
		terminal.ErrorName, terminal.ErrorCode = classified.Name, classified.Code
		terminal.ErrorCategory, terminal.Retryable = classified.Category.String(), classified.Retryable && !result.WriteOutcomeUnknown
		// An admission/decoder/router failure has no provider to blame. Require
		// an actual node-error answer or a classified failed upstream attempt.
		if terminal.Outcome == "failure" && !terminal.CacheHit && !result.WriteOutcomeUnknown && classified.EndpointAtFault() {
			terminal.ProviderFault = result.NodeError && terminal.Provider != ""
			for _, attempt := range terminal.Attempts {
				if fault, ok := common.RouterErrorByName(attempt.ErrorName); ok && attempt.Outcome == "failure" && fault.EndpointAtFault() {
					terminal.ProviderFault = true
				}
			}
		}
		// Registry descriptions are bounded and contain no payload, URL, credentials
		// or caller text. Detailed incidents join attempt logs using GUID/request_id.
		terminal.ErrorMessage = classified.Description
	}
	if terminal.Outcome == "success" && !terminal.CacheHit && terminal.Provider != "" {
		retry, reroute := false, false
		for _, attempt := range terminal.Attempts {
			if !attempt.Parallel && attempt.Outcome == "failure" && attempt.Provider != "" && attempt.Provider != terminal.Provider {
				retry = true
			}
		}
		for _, decision := range terminal.Reroutes {
			for _, alternative := range decision.Alternatives {
				if alternative == terminal.Provider && alternative != decision.Provider {
					reroute = true
				}
			}
		}
		switch {
		case retry && reroute:
			terminal.Recovery = "both"
		case retry:
			terminal.Recovery = "retry"
		case reroute:
			terminal.Recovery = "reroute"
		}
	}
	state.terminal, state.finished = terminal, true
	emit := state.terminalLog
	state.terminalLog = nil
	state.mu.Unlock()
	data.Success = terminal.Outcome == "success"
	data.CacheHit, data.ProviderAddress, data.Latency = terminal.CacheHit, terminal.Provider, terminal.DurationMs
	if recorder, ok := rpccl.consumerMetricsManager.(CustomerMetricsRecorder); ok {
		recorder.RecordCustomerOutcome(terminal)
	}
	if emit != nil {
		emit(terminal)
	} else {
		// Reflection and listener admission may complete without entering the relay
		// server. They still need a durable terminal record, even with OTel disabled.
		utils.LogEvent(CustomerRequestEvent, terminal)
	}
	return true
}

func (state *CustomerRequest) Snapshot() CustomerTerminal {
	state.mu.Lock()
	defer state.mu.Unlock()
	snapshot := state.terminal
	snapshot.Attempts = append([]CustomerAttempt(nil), snapshot.Attempts...)
	snapshot.Reroutes = append([]CustomerReroute(nil), snapshot.Reroutes...)
	for i := range snapshot.Reroutes {
		snapshot.Reroutes[i].Alternatives = append([]string(nil), snapshot.Reroutes[i].Alternatives...)
	}
	return snapshot
}

// CustomerRequestEvent is written only when there is no relay_end to enrich.
const CustomerRequestEvent = "customer_request"
const CustomerRequestSchema = 1

func (t CustomerTerminal) MarshalZerologObject(event *zerolog.Event) {
	payload, _ := json.Marshal(t)
	event.Str("event", CustomerRequestEvent).Int("schema", CustomerRequestSchema).
		Str("chain", t.Chain).Str("api_interface", t.APIInterface).
		Str("GUID", t.GUID).RawJSON("customer_request", payload)
}
