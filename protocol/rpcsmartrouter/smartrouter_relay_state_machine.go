package rpcsmartrouter

import (
	"context"
	"strings"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/relaypolicy"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// RelayStateMachine is the relaycore state machine interface the server drives.
type RelayStateMachine = relaycore.RelayStateMachine

// SmartRouterRelaySender is kept as a type alias for the unified interface
// so that existing test mocks continue to compile.
type SmartRouterRelaySender = relaycore.RelaySenderInf

// SmartRouterStateMachineConfig returns the StateMachineConfig for SmartRouter mode
func SmartRouterStateMachineConfig() relaycore.StateMachineConfig {
	return relaycore.StateMachineConfig{
		EnableCircuitBreaker:    true,
		CircuitBreakerThreshold: 2,
		EnableTimeoutPriority:   true,
		MaxRetries:              MaximumNumberOfTickerRelayRetries,
		SendRelayAttempts:       SendRelayAttempts,
	}
}

// SmartRouterPolicyConfig returns the PolicyConfig for SmartRouter mode
func SmartRouterPolicyConfig() relaypolicy.PolicyConfig {
	return relaypolicy.PolicyConfig{
		MaxRetries:              MaximumNumberOfTickerRelayRetries,
		RelayRetryLimit:         relaycore.RelayRetryLimit,
		DisableBatchRetry:       relaycore.DisableBatchRequestRetry,
		EnableCircuitBreaker:    true,
		CircuitBreakerThreshold: 2,
		SendRelayAttempts:       SendRelayAttempts,
	}
}

// NewSmartRouterRelayStateMachineWithPolicy is the production constructor: it consults the per-method
// cross-validation policy resolver (which lives in this package — relaycore cannot import it) and, when a
// policy applies, injects the resolved params as an override so the unified state machine selects
// CrossValidation regardless of the method's stateful category. resolver may be nil / empty, in which
// case behavior is identical to the header-driven path.
//
// It reads the caller's cross-validation headers here as well, ahead of the state machine, so a policy
// can be resolved against what the caller asked for — and therefore skips that read for a method that
// routes as a write, whose headers are ignored either way. Without the skip this constructor failed such
// a request outright on a header it could not parse (MAG-3603).
func NewSmartRouterRelayStateMachineWithPolicy(
	ctx context.Context,
	usedProviders *routersession.UsedProviders,
	relaySender SmartRouterRelaySender,
	protocolMessage chainlib.ProtocolMessage,
	analytics *metrics.RelayMetrics,
	debugRelays bool,
	resolver *CrossValidationPolicyResolver,
	chainID string,
	apiInterface string,
) (RelayStateMachine, error) {
	var cvOverride *common.CrossValidationParams
	var forbidCallerCV bool
	if resolver.HasPolicies() {
		method := protocolMessage.GetApi().GetName()
		// A forbid-caller-cv policy disables CV for the method: skip the header read entirely (so invalid CV
		// headers do not even error) and signal the state machine to ignore caller headers. This must be
		// checked before Resolve, since Resolve returns applies=false for a forbid policy — which on its own
		// would just let the machine fall back to the caller's headers.
		//
		// A GraphQL request that selects several root fields is named after all of them, and that
		// combined name matches no policy. Each root's policy is consulted instead: a forbid on any
		// root keeps the caller's headers out of the whole request, an enabled policy on any root
		// still applies, and the strictest policy that applies wins, so bundling a governed operation
		// with another can neither escape its policy nor weaken it.
		policyMethods := crossValidationPolicyMethods(apiInterface, method)
		for _, policyMethod := range policyMethods {
			if resolver.ForbidsCallerCV(chainID, apiInterface, policyMethod) {
				forbidCallerCV = true
			}
		}
		// routesAsWrite, not isWrite: the stateful category is what decides routing, and four of
		// the fifteen methods carrying it are not chain writes at all (see the state machine's
		// own note). What matters here is how the method routes.
		routesAsWrite := chainlib.GetStateful(protocolMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS
		// A write's cross-validation headers are not read here, and this is the half of MAG-3603
		// that the state machine cannot fix on its own. Resolve returns (callerParams,
		// callerPresent) for a method that has no policy of its own, so with ANY policy
		// configured — for any method at all — a write's own headers came back as a resolved
		// override, and cvOverride is the machine's FIRST branch, ahead of the write branch by
		// design (Finding A). Routing the write as a write in the machine was therefore inert on
		// every router that had a cross-validation policy.
		//
		// It also stopped the request outright when a value would not parse, before the machine
		// could ignore the headers at all.
		//
		// So the startup guard is NOT what keeps a policy override off a write, which an earlier
		// version of this comment claimed: validateCrossValidationStartup only rejects an ENABLED
		// policy whose own method is stateful, and says nothing about a write with no policy
		// borrowing the caller's headers. This skip is what keeps it off.
		if !routesAsWrite {
			// A forbid keeps out the caller's headers, never the operator's own policies: an enabled
			// policy on another root of the same request still applies, resolved as though the caller
			// sent no headers. The forbid used to skip this lookup too, so an enabled policy did not
			// apply to a request that also selected a forbidden root (MAG-4361).
			var caller common.CrossValidationParams
			var callerPresent bool
			if !forbidCallerCV {
				var err error
				caller, callerPresent, err = protocolMessage.GetCrossValidationParameters()
				if callerPresent && err != nil {
					return nil, utils.FormatError("invalid cross-validation headers", err, utils.LogAttr("GUID", ctx))
				}
			}
			addon, extensions := chainlib.GetAddon(protocolMessage), common.GetExtensionNames(protocolMessage.GetExtensions())
			cvOverride = strictestCrossValidation(resolver, chainID, apiInterface, policyMethods, addon, extensions, caller, callerPresent)
			if cvOverride != nil && callerPresent {
				// The caller's headers shaped this request. What the operator's policies give it
				// without them lets the capacity guard tell a refusal the headers caused from a fleet
				// too short for the policy itself (MAG-6223).
				marked := *cvOverride
				marked.FromCallerHeaders = true
				marked.WithoutCallerHeaders = strictestCrossValidation(resolver, chainID, apiInterface, policyMethods, addon, extensions, common.CrossValidationParams{}, false)
				cvOverride = &marked
			}
			if cvOverride != nil {
				eff := *cvOverride
				if debugRelays {
					utils.FormatDebug("[CrossValidation] per-method policy resolved",
						utils.LogAttr("chainID", chainID),
						utils.LogAttr("apiInterface", apiInterface),
						utils.LogAttr("method", method),
						utils.LogAttr("maxParticipants", eff.MaxParticipants),
						utils.LogAttr("agreementThreshold", eff.AgreementThreshold),
						utils.LogAttr("minGroups", eff.MinGroups),
						utils.LogAttr("callerHeadersPresent", callerPresent),
						utils.LogAttr("GUID", ctx))
				}
			}
		}
		if debugRelays && (forbidCallerCV || routesAsWrite) {
			// Two reasons reach here now, and naming the wrong one sends an operator looking for
			// a policy nobody wrote: before the write skip above, this branch was reachable only
			// when a forbid policy existed. Both can hold at once, and then both are named.
			utils.FormatDebug("[CrossValidation] caller cross-validation headers not consulted",
				utils.LogAttr("reason", callerCVSkipReason(forbidCallerCV, routesAsWrite)),
				utils.LogAttr("chainID", chainID),
				utils.LogAttr("apiInterface", apiInterface),
				utils.LogAttr("method", method),
				utils.LogAttr("GUID", ctx))
		}
	}

	policy := relaypolicy.NewPolicy(SmartRouterPolicyConfig())
	return relaycore.NewUnifiedRelayStateMachine(
		ctx,
		usedProviders,
		relaySender,
		protocolMessage,
		analytics,
		debugRelays,
		SmartRouterStateMachineConfig(),
		policy,
		cvOverride,
		forbidCallerCV,
	)
}

// crossValidationPolicyMethods returns the method names a request's cross-validation policy is
// looked up under: the request's own name, or for a GraphQL request selecting several root fields,
// each root field's name. JSON-RPC batches keep their combined name.
func crossValidationPolicyMethods(apiInterface, method string) []string {
	if strings.EqualFold(apiInterface, spectypes.APIInterfaceGraphQL) && strings.Contains(method, rpcInterfaceMessages.GraphQLMethodSeparator) {
		return strings.Split(method, rpcInterfaceMessages.GraphQLMethodSeparator)
	}
	return []string{method}
}

// strictestCrossValidation is the strictest of the cross-validation shapes resolver gives a request of
// policyMethods on addon and extensions, with the caller's parameters caller (callerPresent: the
// request carried them), or nil when no policy applies to any of them.
func strictestCrossValidation(resolver *CrossValidationPolicyResolver, chainID, apiInterface string, policyMethods []string, addon string, extensions []string, caller common.CrossValidationParams, callerPresent bool) *common.CrossValidationParams {
	var strictest *common.CrossValidationParams
	for _, policyMethod := range policyMethods {
		if eff, applies := resolver.ResolveForRequest(chainID, apiInterface, policyMethod, addon, extensions, caller, callerPresent); applies {
			if strictest == nil || stricterCrossValidation(eff, *strictest) {
				strictest = &eff
			}
		}
	}
	return strictest
}

// stricterCrossValidation reports whether a demands more agreement than b: a higher agreement
// threshold first, then more groups, then per-group quorum, then more participants.
func stricterCrossValidation(a, b common.CrossValidationParams) bool {
	if a.AgreementThreshold != b.AgreementThreshold {
		return a.AgreementThreshold > b.AgreementThreshold
	}
	if a.MinGroups != b.MinGroups {
		return a.MinGroups > b.MinGroups
	}
	if a.PerGroupQuorum != b.PerGroupQuorum {
		return a.PerGroupQuorum
	}
	return a.MaxParticipants > b.MaxParticipants
}

// callerCVSkipReason names, for the --debug-relays line, why the caller's cross-validation headers
// were not consulted. Both causes can hold at once: an operator who followed the advice given before
// MAG-3603 wrote `forbid-caller-cv: true` on a write, and a write now ignores the headers on its own
// account. Naming only the write then hides the policy they wrote, which is the confusion the reason
// exists to prevent, so both are named. Reached only when at least one cause holds.
func callerCVSkipReason(forbidCallerCV, routesAsWrite bool) string {
	switch {
	case routesAsWrite && forbidCallerCV:
		return "method routes as a write (a forbid-caller-cv policy also applies; it is redundant on a write)"
	case routesAsWrite:
		return "method routes as a write"
	default:
		return "forbidden by per-method policy"
	}
}
