package rpcsmartrouter

import (
	"fmt"
	"reflect"
	"sort"
	"strings"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/mitchellh/mapstructure"
	"github.com/spf13/viper"
)

// Per-method cross-validation policy (Phase 1.1).
//
// A policy lives in SmartRouter config, scoped by (chain-id, api-interface, method), and tunes the
// cross-validation knobs for that method. Each knob resolves against the caller's request headers via
// clamp(caller, floor, cap):
//
//   - floor — operator minimum: a caller may always ask stricter (higher) and get it, up to cap.
//   - cap   — operator maximum: it overrides a stricter caller request (clamps it down). It is the only
//     CONFIGURED mechanism that can make the router validate less strictly than a caller asked, and it is
//     an explicit, documented operator decision. One unconfigured mechanism also does: a method in the
//     stateful category ignores the caller's cross-validation headers outright, since cross-validating a
//     broadcast only one node can accept cannot succeed (MAG-3603).
//   - floor == cap expresses an exact/authoritative value.
//
// A bound takes effect only under an ENABLED policy: Resolve hands a disabled policy's caller values back
// untouched, so a floor or cap written without enabled: true clamps nothing today (changing that is its
// own ticket). Such a policy still names a target, so the startup checks still verify that the target is
// served (governsRequests).
//
// With no policy for a method, behavior is exactly caller-driven (backwards compatible). A policy with
// Enabled=true forces cross-validation on even when the caller sent no headers; Enabled=false means the
// operator does not mandate CV for the method (caller headers still work) — UNLESS ForbidCallerCV is set,
// which truly disables cross-validation for the method (caller headers are ignored). Enabled and
// ForbidCallerCV are mutually exclusive (mandate vs. forbid) and the combination is rejected at load.
//
// This type and resolver are pure: they do not touch the relay hot path. Wiring the resolver into the
// state machine's selection decision is a separate step.

// Default knob values applied when an enabled policy specifies neither a caller value nor a floor. Under an
// enabled policy each one is also the floor of a knob written without one (MAG-2784, resolveKnob).
const (
	defaultEnabledMaxParticipants    = 3
	defaultEnabledAgreementThreshold = 2
	defaultEnabledMinGroups          = 1
)

// participantsPrimary and participantsAll are max-participants' two string sentinels (MAG-2783):
// every non-backup upstream configured for the request's chain and interface, or every upstream
// including backups.
const (
	participantsPrimary = "primary"
	participantsAll     = "all"
)

// Bound is an optional [Floor, Cap] range for one cross-validation knob. A nil side is unbounded.
type Bound struct {
	Floor *int `yaml:"floor,omitempty" json:"floor,omitempty" mapstructure:"floor,omitempty"`
	Cap   *int `yaml:"cap,omitempty" json:"cap,omitempty" mapstructure:"cap,omitempty"`
	// Participants is "primary", "all", or "" (MAG-2783). Only max-participants may set it — Validate
	// rejects it on agreement-threshold/min-groups. It names a count the resolver cannot know at parse
	// time (how many providers this endpoint actually has), so it is a placeholder: Floor and Cap stay
	// nil until CrossValidationPolicyResolver.SetParticipantCounts replaces it with a concrete
	// Bound{Floor: &n} once the endpoint's provider counts are known, after which every other call site
	// (resolveKnob, Resolve, the capacity guards) sees an ordinary resolved Bound and needs no knowledge
	// of this field at all.
	Participants string `yaml:"-" json:"-" mapstructure:"-"`
}

// CrossValidationPolicy is a per-method cross-validation policy.
type CrossValidationPolicy struct {
	Enabled            bool  `yaml:"enabled,omitempty" json:"enabled,omitempty" mapstructure:"enabled,omitempty"`
	MaxParticipants    Bound `yaml:"max-participants,omitempty" json:"max-participants,omitempty" mapstructure:"max-participants,omitempty"`
	AgreementThreshold Bound `yaml:"agreement-threshold,omitempty" json:"agreement-threshold,omitempty" mapstructure:"agreement-threshold,omitempty"`
	MinGroups          Bound `yaml:"min-groups,omitempty" json:"min-groups,omitempty" mapstructure:"min-groups,omitempty"`
	// PerGroupQuorum upgrades the MinGroups diversity requirement to per-group quorum (2.3): each of
	// MinGroups groups must independently reach AgreementThreshold matching responses and the per-group
	// winners must agree. Operator-only bool (no caller override). Requires MinGroups > 1.
	PerGroupQuorum bool `yaml:"per-group-quorum,omitempty" json:"per-group-quorum,omitempty" mapstructure:"per-group-quorum,omitempty"`
	// ForbidCallerCV truly disables cross-validation for this method: even if a request sends the
	// router-cross-validation-* headers, the router will NOT cross-validate — the method routes by its normal
	// stateful/stateless category. This is the explicit "disable cross-validation for specific methods" knob
	// (PRD UC-1). It is mutually exclusive with Enabled (Enabled mandates CV; ForbidCallerCV forbids it) and
	// the combination is rejected by Validate. The other knobs are ignored when this is set. It forbids the
	// caller, not the operator: a GraphQL request that bundles this method with a root whose policy is
	// enabled is still cross-validated, under that policy and without the caller's headers (MAG-4361).
	ForbidCallerCV bool `yaml:"forbid-caller-cv,omitempty" json:"forbid-caller-cv,omitempty" mapstructure:"forbid-caller-cv,omitempty"`
}

// CrossValidationPolicyEntry is one entry in the `cross-validation.policies` list. method is a string
// value (not a map key) so its casing is preserved — viper lower-cases map keys, which would corrupt
// case-sensitive RPC method names. This list shape also matches the existing `direct-rpc:` / `endpoints:`
// config style.
type CrossValidationPolicyEntry struct {
	ChainID               string `yaml:"chain-id,omitempty" json:"chain-id,omitempty" mapstructure:"chain-id"`
	ApiInterface          string `yaml:"api-interface,omitempty" json:"api-interface,omitempty" mapstructure:"api-interface"`
	Method                string `yaml:"method,omitempty" json:"method,omitempty" mapstructure:"method"`
	CrossValidationPolicy `yaml:",inline" mapstructure:",squash"`
}

// CrossValidationConfig is the parsed `cross-validation:` config block.
type CrossValidationConfig struct {
	Policies []CrossValidationPolicyEntry `yaml:"policies,omitempty" json:"policies,omitempty" mapstructure:"policies,omitempty"`
}

// CrossValidationPolicyResolver resolves the effective cross-validation params for a request. It is
// immutable after construction and safe for concurrent use.
type CrossValidationPolicyResolver struct {
	policies  map[string]CrossValidationPolicy // keyed by policyKey(chain, api, method)
	positions map[string]int                   // same keys: the policy's index in the configured list
	// backups is the backup-tier count SetParticipantCounts resolved max-participants: all against
	// (allCount - primaryCount), so the startup prediction counts the same backups that policy's count
	// includes (MAG-2783). 0 until SetParticipantCounts runs.
	backups int
	// primaries is the primary count SetParticipantCounts resolved max-participants: primary against.
	primaries int
	// methodGaps, once SetMethodGaps wires it, counts the primaries (by group) and the backups with no
	// url for a request's method on its add-on and extensions in their config (node url methods
	// lists), so "primary" and "all" resolve per request to the providers that can take its route
	// (maxParticipantsBound), and the startup prediction counts per route (crossValidationShortfall,
	// crossValidationRouteShortfalls).
	methodGaps func(method, addon string, extensions []string) (primariesByGroup map[string]int, backups int)
}

// policyKeySeparator joins the three identifiers in a policy key. NUL is used because it cannot appear in a
// chain-id, api-interface, or RPC method name, so it delimits the parts unambiguously. policyKeyPrefix and
// splitPolicyKey MUST use the same separator — hence the shared constant.
const policyKeySeparator = "\x00"

// policyKeyPrefix builds the chain+api portion shared by every policy key for an endpoint (method-agnostic),
// including the trailing separator. A key belongs to the endpoint iff strings.HasPrefix(key, thisPrefix):
// the trailing separator bounds the api segment so "eth"/"1" cannot prefix-match "eth"/"10". chain-id and
// api-interface are matched case-insensitively (deployment identifiers), so they are lowercased here.
func policyKeyPrefix(chainID, apiInterface string) string {
	return strings.ToLower(chainID) + policyKeySeparator + strings.ToLower(apiInterface) + policyKeySeparator
}

// policyKey builds the canonical lookup key as prefix + method (method names are matched exactly — RPC
// methods are case-sensitive). Defining it as policyKeyPrefix + method is what makes the HasPrefix-based
// endpoint filtering correct by construction: the full key and the filter prefix can never disagree.
func policyKey(chainID, apiInterface, method string) string {
	return policyKeyPrefix(chainID, apiInterface) + method
}

// NewCrossValidationPolicyResolver flattens and validates the nested config into a resolver. An empty or
// nil config yields a resolver with no policies (every request resolves to pure caller-driven behavior).
func NewCrossValidationPolicyResolver(cfg CrossValidationConfig) (*CrossValidationPolicyResolver, error) {
	r := &CrossValidationPolicyResolver{policies: map[string]CrossValidationPolicy{}, positions: map[string]int{}}
	for i, entry := range cfg.Policies {
		if entry.ChainID == "" || entry.ApiInterface == "" || entry.Method == "" {
			return nil, fmt.Errorf("cross-validation policy #%d must set chain-id, api-interface, and method", i)
		}
		if err := entry.CrossValidationPolicy.Validate(); err != nil {
			return nil, fmt.Errorf("invalid cross-validation policy for %s/%s/%s: %w", entry.ChainID, entry.ApiInterface, entry.Method, err)
		}
		key := policyKey(entry.ChainID, entry.ApiInterface, entry.Method)
		if _, dup := r.policies[key]; dup {
			return nil, fmt.Errorf("duplicate cross-validation policy for %s/%s/%s", entry.ChainID, entry.ApiInterface, entry.Method)
		}
		r.policies[key] = entry.CrossValidationPolicy
		r.positions[key] = i
	}
	return r, nil
}

// SetParticipantCounts resolves every policy's max-participants "primary"/"all" sentinel (MAG-2783)
// against this endpoint's actual provider counts by filling in Floor — after this call, resolveKnob,
// Resolve, headerlessParams and the capacity guards all see an ordinary Floor/Cap and need no
// knowledge of Participants to compute the right number. A policy with no sentinel is left untouched.
//
// Must be called once, after construction and before the resolver serves any request. One
// CrossValidationPolicyResolver instance is built fresh per endpoint inside ServeRPCRequests (from the
// same global config every endpoint parses), so baking one endpoint's counts into it never leaks to
// another endpoint's policies sharing the same resolver — a policy for a different chain/interface is
// never looked up through this instance.
//
// primaryCount is every configured direct-rpc provider for this chain and interface; allCount also
// includes backup-direct-rpc. Both are the same layout the boot-time capacity advisory already counts
// from (validateCrossValidationFleet's configuredProviderGroups), so "primary"/"all" ends up governed
// by the exact same insufficient-capacity / insufficient-groups guards a numeric value always was.
func (r *CrossValidationPolicyResolver) SetParticipantCounts(primaryCount, allCount int) {
	if r == nil {
		return
	}
	r.backups = max(allCount-primaryCount, 0)
	r.primaries = primaryCount
	for key, p := range r.policies {
		switch p.MaxParticipants.Participants {
		case participantsPrimary:
			n := primaryCount
			p.MaxParticipants.Floor = &n
			r.policies[key] = p
		case participantsAll:
			n := allCount
			p.MaxParticipants.Floor = &n
			r.policies[key] = p
		default:
			continue
		}
		// Participants is deliberately NOT cleared: Resolve reads it afterward to set
		// CrossValidationParams.IncludeBackups ("all" only — "primary" never draws on backups).
		// resolveKnob/Resolve/the capacity guards only ever read Floor/Cap, so leaving it behind
		// changes nothing for them.
	}
}

// SetMethodGaps wires the count of providers with no url for a request's route in their config. With
// it, max-participants: primary and all are the providers that can take the request's method on its
// add-on and extensions: a provider a node url methods list keeps the method off is left out of the
// policy's count, as the request-time guard leaves it out of the request's candidates. The gaps are read
// from the providers that passed verification, so a methods list alone never leaves the policy unmet
// while every configured provider is up. A configured provider that is down still refuses the policy, as
// a down primary always did, and one that failed verification is counted as able to take every route
// until it is admitted, even when its lists would leave it out. Without SetMethodGaps, the counts
// SetParticipantCounts recorded apply to every route. Must be called once, before the resolver serves any request; gaps is called per request
// and must be safe for concurrent use.
func (r *CrossValidationPolicyResolver) SetMethodGaps(gaps func(method, addon string, extensions []string) (primariesByGroup map[string]int, backups int)) {
	if r == nil {
		return
	}
	r.methodGaps = gaps
}

// methodGapCounts is methodGaps for a request of method on addon and extensions, or nothing when
// SetMethodGaps has not run.
func (r *CrossValidationPolicyResolver) methodGapCounts(method, addon string, extensions []string) (primariesByGroup map[string]int, backups int) {
	if r == nil || r.methodGaps == nil {
		return nil, 0
	}
	return r.methodGaps(method, addon, extensions)
}

// maxParticipantsBound is a policy's max-participants bound for a request of method on addon and
// extensions. A "primary" or "all" bound counts only the providers that have a url for that route
// (SetMethodGaps); any other bound is returned as configured.
func (r *CrossValidationPolicyResolver) maxParticipantsBound(b Bound, method, addon string, extensions []string) Bound {
	if b.Participants != participantsPrimary && b.Participants != participantsAll {
		return b
	}
	gapsByGroup, gapBackups := r.methodGapCounts(method, addon, extensions)
	if len(gapsByGroup) == 0 && gapBackups == 0 {
		return b
	}
	gapPrimaries := 0
	for _, n := range gapsByGroup {
		gapPrimaries += n
	}
	n := max(r.primaries-gapPrimaries, 0)
	if b.Participants == participantsAll {
		n += max(r.backups-gapBackups, 0)
	}
	b.Floor = &n
	return b
}

// participantBackups returns the backup count SetParticipantCounts recorded, 0 for a nil resolver.
func (r *CrossValidationPolicyResolver) participantBackups() int {
	if r == nil {
		return 0
	}
	return r.backups
}

// PreflightValidateCrossValidationConfig runs the context-free half of cross-validation config
// validation — everything decidable from the config text alone: the enabled/forbid-caller-cv
// contradiction, missing chain-id/api-interface/method, duplicate policies, out-of-range bounds, and a
// policy whose chain-id and api-interface name no configured endpoint (MAG-3604). A request looks its
// policy up by the endpoint it arrived on, so such a policy is stored under a key no request builds: it
// never applies, and nothing at runtime would say so.
//
// This exists to run at process start, before the router boots anything (MAG-3022). The same parse and
// resolver construction happen again per endpoint inside ServeRPCRequests, which is where the resolver
// the relay path uses is actually built — but by then the router has dialed every provider and logged
// that it is listening, so a config error there surfaces as a crash loop from an apparently-started
// router. Rejecting the config here costs a few milliseconds and one extra parse, and means a
// contradictory policy never gets that far.
//
// The checks that need spec or provider context cannot move here. The two that need only the spec (the
// stateful-write guard and the method guard) run in CreateSmartRouterEndpoint as soon as the spec is
// loaded, behind the boot configuration barrier, so their refusal still precedes every listener (see
// cross_validation_boot.go). The capacity bounds need the endpoint's configured providers and stay in
// validateCrossValidationStartup.
func PreflightValidateCrossValidationConfig(v *viper.Viper, endpoints []*routersession.RPCEndpoint) error {
	cfg, err := ParseCrossValidationConfig(v)
	if err != nil {
		return err
	}
	if _, err = NewCrossValidationPolicyResolver(cfg); err != nil {
		return err
	}
	return validatePolicyEndpoints(cfg, endpoints)
}

// validatePolicyEndpoints rejects every policy that governs requests (see governsRequests) whose chain-id
// and api-interface match none of the endpoints, compared the way a request finds its policy
// (policyKeyPrefix). It names each by its position in the list as well as its identifiers, because the
// log redactor mistakes a gRPC method name for a url and hides its method part. A policy that governs
// nothing does nothing by design, so it is left alone.
func validatePolicyEndpoints(cfg CrossValidationConfig, endpoints []*routersession.RPCEndpoint) error {
	served := make(map[string]struct{}, len(endpoints))
	servedNames := make([]string, 0, len(endpoints))
	for _, endpoint := range endpoints {
		served[policyKeyPrefix(endpoint.ChainID, endpoint.ApiInterface)] = struct{}{}
		servedNames = append(servedNames, endpoint.ChainID+"/"+endpoint.ApiInterface)
	}
	var unserved []string
	for i, entry := range cfg.Policies {
		if !entry.governsRequests() {
			continue
		}
		if _, ok := served[policyKeyPrefix(entry.ChainID, entry.ApiInterface)]; !ok {
			unserved = append(unserved, fmt.Sprintf("policy #%d %s/%s/%s", i, entry.ChainID, entry.ApiInterface, entry.Method))
		}
	}
	if len(unserved) > 0 {
		return fmt.Errorf("cross-validation policies name a chain-id and api-interface that no endpoint serves, so they would never apply: %s (endpoints: %s); set each policy's chain-id and api-interface to the endpoint it is meant for, as that endpoint is listed",
			strings.Join(unserved, ", "), strings.Join(servedNames, ", "))
	}
	return nil
}

// governsRequests reports whether the policy is meant to change how a request is served, and so names a
// target worth checking (MAG-3604): enabled mandates cross-validation, forbid-caller-cv disables it, and a
// floor or cap is a bound the operator wants applied. A policy with none of them leaves the method
// caller-driven, exactly as if it were absent, and is left alone.
//
// The bound case is checked although it clamps nothing today (Resolve applies bounds only under an enabled
// policy): an operator who wrote a cap meant it for a real target, and a cap-only policy with a typo in
// its target is the one shape that is otherwise invisible in every direction — it is neither refused,
// nor counted, nor logged.
func (p CrossValidationPolicy) governsRequests() bool {
	return p.Enabled || p.ForbidCallerCV || p.hasBounds()
}

// hasBounds reports whether any knob carries a floor or a cap. A max-participants "primary"/"all" counts:
// it resolves to a floor (MAG-2783), only later than a number does.
func (p CrossValidationPolicy) hasBounds() bool {
	for _, b := range []Bound{p.MaxParticipants, p.AgreementThreshold, p.MinGroups} {
		if b.Floor != nil || b.Cap != nil || b.Participants != "" {
			return true
		}
	}
	return false
}

// HasPolicies reports whether any policy is configured (used to keep the no-policy path identical to today).
func (r *CrossValidationPolicyResolver) HasPolicies() bool {
	return r != nil && len(r.policies) > 0
}

// ForbidsCallerCV reports whether a per-method policy explicitly forbids caller-driven cross-validation for
// this method. When true, the state machine must ignore the request's cross-validation headers and route
// the method by its normal category — this is what truly disables CV for the method (PRD UC-1). Only a
// non-enabled policy can forbid (Enabled and ForbidCallerCV are mutually exclusive, enforced by Validate),
// so the !Enabled guard is belt-and-suspenders against a misconfiguration slipping past validation.
func (r *CrossValidationPolicyResolver) ForbidsCallerCV(chainID, apiInterface, method string) bool {
	if r == nil {
		return false
	}
	policy, ok := r.policies[policyKey(chainID, apiInterface, method)]
	return ok && policy.ForbidCallerCV && !policy.Enabled
}

// PolicyRef names one configured policy the way the startup errors and the startup log do: by its
// position in cross-validation.policies (counting from 0) and its method. The position is what survives
// the log redactor, which mistakes a gRPC method name for a url and prints its method part as [redacted];
// two policies on one gRPC service would otherwise be indistinguishable in a log line.
type PolicyRef struct {
	Position int
	Method   string
}

// String renders the reference as it appears in errors and logs: "policy #3 eth_getBalance".
func (ref PolicyRef) String() string {
	return fmt.Sprintf("policy #%d %s", ref.Position, ref.Method)
}

// PolicyRefs returns, sorted by method, the policies for the given chain/api that govern requests (see
// governsRequests): the ones a request arriving on that endpoint is held to. A policy that governs nothing
// is a no-op by design and is not counted. There is deliberately no whole-configuration count: printed
// beside one endpoint, it read as that endpoint's (MAG-3604). The position comes back with the method so
// no caller has to look it up again — and so none can print a position that does not exist.
func (r *CrossValidationPolicyResolver) PolicyRefs(chainID, apiInterface string) []PolicyRef {
	if r == nil {
		return nil
	}
	prefix := policyKeyPrefix(chainID, apiInterface)
	var refs []PolicyRef
	for key, policy := range r.policies {
		if strings.HasPrefix(key, prefix) && policy.governsRequests() {
			refs = append(refs, PolicyRef{Position: r.positions[key], Method: strings.TrimPrefix(key, prefix)})
		}
	}
	sort.Slice(refs, func(i, j int) bool { return refs[i].Method < refs[j].Method })
	return refs
}

// PolicyMethods returns the methods of PolicyRefs, sorted, for callers that need the names alone.
func (r *CrossValidationPolicyResolver) PolicyMethods(chainID, apiInterface string) []string {
	refs := r.PolicyRefs(chainID, apiInterface)
	if len(refs) == 0 {
		return nil
	}
	methods := make([]string, 0, len(refs))
	for _, ref := range refs {
		methods = append(methods, ref.Method)
	}
	return methods
}

// policyRefStrings renders refs for a log attribute or an error.
func policyRefStrings(refs []PolicyRef) []string {
	out := make([]string, 0, len(refs))
	for _, ref := range refs {
		out = append(out, ref.String())
	}
	return out
}

// MaxResolvedMinGroups returns the largest no-caller resolved min-groups among ENABLED policies for the
// given chain/api (0 if none). Used by the startup capacity check: if it exceeds the number of distinct
// provider groups configured for the endpoint, no request can ever satisfy that policy. min-groups has no
// caller header, so the no-caller value is the maximum a request will ever require.
func (r *CrossValidationPolicyResolver) MaxResolvedMinGroups(chainID, apiInterface string) int {
	if r == nil {
		return 0
	}
	prefix := policyKeyPrefix(chainID, apiInterface)
	maxMinGroups := 0
	for key, policy := range r.policies {
		if !policy.Enabled {
			continue
		}
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		if mg := resolveKnob(0, false, policy.MinGroups, defaultEnabledMinGroups); mg > maxMinGroups {
			maxMinGroups = mg
		}
	}
	return maxMinGroups
}

// PerGroupRequirement is the no-caller resolved (min-groups, agreement-threshold) shape of one enabled
// per-group-quorum policy: the request needs MinGroups distinct groups that EACH have >= Threshold
// providers. Used by the startup capacity check.
type PerGroupRequirement struct {
	MinGroups int
	Threshold int
}

// PerGroupRequirements returns the no-caller resolved requirement of every ENABLED per-group-quorum policy
// for the given chain/api. Empty when no per-group policy applies. The threshold has a caller header, so a
// caller could raise it at runtime (failing group-quorum-unmet), but the no-caller value is what a
// well-provisioned fleet must support to satisfy the policy by default.
func (r *CrossValidationPolicyResolver) PerGroupRequirements(chainID, apiInterface string) []PerGroupRequirement {
	if r == nil {
		return nil
	}
	prefix := policyKeyPrefix(chainID, apiInterface)
	var reqs []PerGroupRequirement
	for key, policy := range r.policies {
		if !policy.Enabled || !policy.PerGroupQuorum {
			continue
		}
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		minGroups := resolveKnob(0, false, policy.MinGroups, defaultEnabledMinGroups)
		threshold := resolveKnob(0, false, policy.AgreementThreshold, defaultEnabledAgreementThreshold)
		reqs = append(reqs, PerGroupRequirement{MinGroups: minGroups, Threshold: threshold})
	}
	return reqs
}

// MinGroupsRequirement is the no-caller resolved (min-groups, agreement-threshold) shape of one enabled
// DEFAULT-mode (non-per-group) policy. Used only by the startup SPOF advisory, not a capacity bound: in
// default mode the threshold counts agreement ACROSS groups, so a fleet with under-staffed groups is still
// satisfiable — the requirement is informational, surfacing the threshold each diversity policy weighs.
type MinGroupsRequirement struct {
	MinGroups int
	Threshold int
}

// MinGroupsRequirements returns the no-caller resolved requirement of every ENABLED default-mode
// (non-per-group) policy for the given chain/api. Empty when none apply. The per-group variant has its own
// PerGroupRequirements; the two are disjoint by the PerGroupQuorum flag so a policy is reported by exactly
// one of them. Used by the startup SPOF warning to compare each diversity policy's threshold against the
// configured group sizes.
func (r *CrossValidationPolicyResolver) MinGroupsRequirements(chainID, apiInterface string) []MinGroupsRequirement {
	if r == nil {
		return nil
	}
	prefix := policyKeyPrefix(chainID, apiInterface)
	var reqs []MinGroupsRequirement
	for key, policy := range r.policies {
		if !policy.Enabled || policy.PerGroupQuorum {
			continue
		}
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		minGroups := resolveKnob(0, false, policy.MinGroups, defaultEnabledMinGroups)
		threshold := resolveKnob(0, false, policy.AgreementThreshold, defaultEnabledAgreementThreshold)
		reqs = append(reqs, MinGroupsRequirement{MinGroups: minGroups, Threshold: threshold})
	}
	return reqs
}

// ParseCrossValidationConfig reads the optional top-level `cross-validation:` block from viper config.
// An absent key yields an empty config (fully backwards compatible). Each knob accepts either the object
// form `{floor: N, cap: M}` or the scalar shorthand `N` (meaning `{floor: N}`). max-participants alone
// also accepts the string shorthand `primary` or `all` (MAG-2783): every non-backup upstream configured
// for the request's chain and interface, or every upstream including backups. Resolved once the
// endpoint's actual provider counts are known — see CrossValidationPolicyResolver.SetParticipantCounts.
func ParseCrossValidationConfig(v *viper.Viper) (CrossValidationConfig, error) {
	var cfg CrossValidationConfig
	if v == nil || !v.IsSet(common.CrossValidationConfigName) {
		return cfg, nil
	}
	hook := viper.DecodeHook(mapstructure.ComposeDecodeHookFunc(boundScalarShorthandHook()))
	if err := v.UnmarshalKey(common.CrossValidationConfigName, &cfg, hook); err != nil {
		return cfg, fmt.Errorf("could not unmarshal %q config: %w", common.CrossValidationConfigName, err)
	}
	return cfg, nil
}

// boundScalarShorthandHook lets a Bound be written as a bare integer: `agreement-threshold: 2` is decoded
// as `{floor: 2}`. The object form (a map) is passed through untouched for normal decoding.
//
// Cross-validation knobs are whole-number counts, so only integer scalars are accepted — except the two
// string sentinels below. Float (`2.0`/`2.9`) and other quoted-string (`"2"`) scalars are rejected at
// parse time with a clear error rather than coerced — the float tolerance was a leftover from the
// percentage-quorum era (when a fractional `0.66` was meaningful) and is no longer valid now that the
// threshold is an integer count.
//
// `"primary"` and `"all"` (MAG-2783) decode to a placeholder Bound{Participants: ...} instead of a
// number: this hook has no field name to check against (mapstructure hooks see only types), so it
// accepts the sentinel on whichever knob wrote it and leaves rejecting it on agreement-threshold or
// min-groups to Validate, which does know the field name.
func boundScalarShorthandHook() mapstructure.DecodeHookFuncType {
	boundType := reflect.TypeOf(Bound{})
	return func(from reflect.Type, to reflect.Type, data interface{}) (interface{}, error) {
		if to != boundType {
			return data, nil
		}
		switch from.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			n, err := scalarToInt(data)
			if err != nil {
				return nil, fmt.Errorf("invalid cross-validation knob value %v: %w", data, err)
			}
			return Bound{Floor: &n}, nil
		case reflect.String:
			if s, _ := data.(string); s == participantsPrimary || s == participantsAll {
				return Bound{Participants: s}, nil
			}
			return nil, fmt.Errorf(`invalid cross-validation knob value %v: must be a whole-number integer, "primary", or "all"`, data)
		case reflect.Float32, reflect.Float64:
			return nil, fmt.Errorf("invalid cross-validation knob value %v: must be a whole-number integer, not a %s", data, from.Kind())
		default:
			return data, nil // object form: let mapstructure decode the map into Bound
		}
	}
}

// scalarToInt converts a YAML integer scalar to an int for the Bound shorthand. Cross-validation knobs are
// whole-number counts; only integer kinds reach here (the hook rejects float/string scalars upstream).
func scalarToInt(data interface{}) (int, error) {
	switch x := data.(type) {
	case int:
		return x, nil
	case int8:
		return int(x), nil
	case int16:
		return int(x), nil
	case int32:
		return int(x), nil
	case int64:
		return int(x), nil
	case uint:
		return int(x), nil
	case uint8:
		return int(x), nil
	case uint16:
		return int(x), nil
	case uint32:
		return int(x), nil
	case uint64:
		return int(x), nil
	default:
		return 0, fmt.Errorf("must be a whole-number integer, got %T", data)
	}
}

// Resolve returns the effective cross-validation params for a request and whether cross-validation
// applies. callerParams/callerPresent come from the request's cross-validation headers.
//
// Precedence: no policy or a disabled policy => pure caller-driven (backwards compatible). A
// forbid-caller-cv policy => never applies (CV is disabled for the method; the caller-driven header read
// must be suppressed separately via ForbidsCallerCV, since applies=false alone means "defer to caller").
// An enabled policy => CV applies, with each knob = clamp(caller-or-floor-or-default, floor, cap). The
// structural invariants agreement-threshold <= max-participants and min-groups <= max-participants are
// enforced on the final values so the resolved quorum shape is always satisfiable.
func (r *CrossValidationPolicyResolver) Resolve(chainID, apiInterface, method string, callerParams common.CrossValidationParams, callerPresent bool) (common.CrossValidationParams, bool) {
	return r.ResolveForRequest(chainID, apiInterface, method, "", nil, callerParams, callerPresent)
}

// ResolveForRequest is Resolve for a request of method on addon and extensions: max-participants:
// primary and all count the providers that can take that route (maxParticipantsBound), the candidates
// the request-time guard counts for it. Resolve is the base collection's.
func (r *CrossValidationPolicyResolver) ResolveForRequest(chainID, apiInterface, method, addon string, extensions []string, callerParams common.CrossValidationParams, callerPresent bool) (common.CrossValidationParams, bool) {
	if r == nil {
		return callerParams, callerPresent
	}
	policy, hasPolicy := r.policies[policyKey(chainID, apiInterface, method)]
	if hasPolicy && policy.ForbidCallerCV {
		// CV is forbidden for this method: never produce an override. The state machine reads
		// ForbidsCallerCV separately to also suppress its own header-driven CV decision — without that,
		// returning false here would just make the machine fall back to reading the caller's headers.
		return common.CrossValidationParams{}, false
	}
	if !hasPolicy || !policy.Enabled {
		// No policy, or operator does not mandate CV here: caller headers alone decide.
		return callerParams, callerPresent
	}

	eff := common.CrossValidationParams{
		MaxParticipants:    resolveKnob(callerParams.MaxParticipants, callerPresent, r.maxParticipantsBound(policy.MaxParticipants, method, addon, extensions), defaultEnabledMaxParticipants),
		AgreementThreshold: resolveKnob(callerParams.AgreementThreshold, callerPresent, policy.AgreementThreshold, defaultEnabledAgreementThreshold),
		// There is no caller header for min-groups, so it is resolved purely from the policy.
		MinGroups: resolveKnob(0, false, policy.MinGroups, defaultEnabledMinGroups),
	}

	// Protect the operator mandate against a caller-shrunk max-participants. max-participants IS caller-
	// controllable and is not required to carry a floor, so without this guard a caller could send a small
	// max-participants (down to 1) and force the clamps below to drop agreement-threshold / min-groups
	// beneath the operator's no-caller minimums — silently weakening, or at max-participants:1 entirely
	// disabling, an enabled policy (min-groups has no caller header at all). Floor the effective
	// max-participants at the operator's no-caller threshold and min-groups so the clamps below can only
	// ever lower a caller who asked for a STRICTER quorum than max-participants can hold. A caller may
	// still RAISE max-participants (the approved cap-loosening).
	operatorThreshold := resolveKnob(0, false, policy.AgreementThreshold, defaultEnabledAgreementThreshold)
	operatorMinGroups := resolveKnob(0, false, policy.MinGroups, defaultEnabledMinGroups)
	if operatorThreshold > eff.MaxParticipants {
		eff.MaxParticipants = operatorThreshold
	}
	if operatorMinGroups > eff.MaxParticipants {
		eff.MaxParticipants = operatorMinGroups
	}
	// Fit a caller who asked for a stricter threshold/min-groups than max-participants can hold (the
	// operator floors are already protected above, so this only reduces caller-raised values).
	if eff.AgreementThreshold > eff.MaxParticipants {
		eff.AgreementThreshold = eff.MaxParticipants
	}
	if eff.MinGroups > eff.MaxParticipants {
		eff.MinGroups = eff.MaxParticipants
	}
	// Per-group quorum is meaningless without real group diversity, so only activate it when MinGroups > 1
	// survives the clamping above. Config feasibility (max-participants >= min-groups * threshold) is
	// enforced by Validate(); a caller-induced infeasibility surfaces at runtime as group-quorum-unmet.
	eff.PerGroupQuorum = policy.PerGroupQuorum && eff.MinGroups > 1
	// max-participants: all (MAG-2783) — selection must top up a primary-only shortfall from the
	// backup tier to reach MaxParticipants, rather than treating backups as the emergency-only
	// fallback they are for every other request. "primary" never sets this: it IS the primary count,
	// so there is never a shortfall to top up. SetParticipantCounts leaves Participants in place
	// specifically so this read still works after Floor has been filled in.
	eff.IncludeBackups = policy.MaxParticipants.Participants == participantsAll
	return eff, true
}

// headerlessShape is one ENABLED policy's method and what Resolve gives a request of it that sends no
// cross-validation headers: the shape the request-time capacity guard holds such a request to.
type headerlessShape struct {
	method string
	params common.CrossValidationParams
}

// headerlessShapes returns the headerlessShape of every ENABLED policy of the given chain/api. Its callers
// are the startup prediction in crossValidationShortfall and the boot advisory.
func (r *CrossValidationPolicyResolver) headerlessShapes(chainID, apiInterface string) []headerlessShape {
	if r == nil {
		return nil
	}
	prefix := policyKeyPrefix(chainID, apiInterface)
	var shapes []headerlessShape
	for key, policy := range r.policies {
		if !policy.Enabled || !strings.HasPrefix(key, prefix) {
			continue
		}
		method := strings.TrimPrefix(key, prefix)
		params, _ := r.Resolve(chainID, apiInterface, method, common.CrossValidationParams{}, false)
		shapes = append(shapes, headerlessShape{method: method, params: params})
	}
	return shapes
}

// headerlessParams is headerlessShapes without the methods.
func (r *CrossValidationPolicyResolver) headerlessParams(chainID, apiInterface string) []common.CrossValidationParams {
	shapes := r.headerlessShapes(chainID, apiInterface)
	params := make([]common.CrossValidationParams, 0, len(shapes))
	for _, shape := range shapes {
		params = append(params, shape.params)
	}
	return params
}

// resolveKnob computes one knob's effective value: start from the caller value (if present), else the
// floor (if set), else the default; then clamp into [floor, cap].
//
// The floor side of that clamp is the default itself when no explicit floor is configured (MAG-2784):
// without this, a caller-present value below the default went completely unclamped whenever a policy
// carried no floor, so "enabled: true" with nothing else configured let a caller weaken the policy
// below what that same policy gives a caller who sends no headers at all — the one case "enabled"
// is supposed to rule out. An explicit floor still wins over the default either way, exactly as
// before: this only fills in a floor where none was written, never overrides one that was.
func resolveKnob(callerVal int, callerPresent bool, b Bound, def int) int {
	base := def
	switch {
	case callerPresent:
		base = callerVal
	case b.Floor != nil:
		base = *b.Floor
	}
	floor := b.Floor
	if floor == nil {
		floor = &def
	}
	if base < *floor {
		base = *floor
	}
	if b.Cap != nil && base > *b.Cap {
		base = *b.Cap
	}
	return base
}

// ValidateNoStatefulPolicies rejects an enabled policy whose method is stateful (a write /
// CONSISTENCY_SELECT_ALL_PROVIDERS method). Cross-validating a write response is a no-op (the response is
// a deterministic acknowledgement, not an observation), and selection-mode precedence would route such a
// method into CrossValidation — so an enabled policy on a write is a configuration error. isStateful is
// injected (it needs loaded specs) and is called per enabled policy at startup.
//
// This covers the OPERATOR direction only — an enabled policy whose own method is stateful — and that is
// all it covers. It says nothing about a write with no policy of its own, whose caller headers Resolve
// would return as an override; the skip in NewSmartRouterRelayStateMachineWithPolicy is what stops that,
// and the stateful branch in the state machine is what routes the write once nothing has overridden it.
// So the caller direction is refused in both layers, not in the state machine alone (MAG-3603).
//
// The two directions differ deliberately: a misconfigured operator should not be able to start the
// router, while a caller whose client library cross-validates everything should still be able to submit
// a transaction.
func (r *CrossValidationPolicyResolver) ValidateNoStatefulPolicies(isStateful func(chainID, apiInterface, method string) bool) error {
	if r == nil || isStateful == nil {
		return nil
	}
	for key, policy := range r.policies {
		if !policy.Enabled {
			continue
		}
		chainID, apiInterface, method := splitPolicyKey(key)
		if isStateful(chainID, apiInterface, method) {
			return fmt.Errorf("cross-validation policy on stateful method %s/%s/%s is not allowed: cross-validating a transaction-submission response is a no-op (the response is an acknowledgement, not an observation); strengthen write paths via the stateful fan-out instead", chainID, apiInterface, method)
		}
	}
	return nil
}

// splitPolicyKey reverses policyKey into its three parts; chain-id and api-interface come back lowercased.
// Endpoint filtering uses HasPrefix with policyKeyPrefix instead — this is only for the few callers that
// need the method back out of the key (e.g. ValidateNoStatefulPolicies, which reports the offending method).
func splitPolicyKey(key string) (chainID, apiInterface, method string) {
	parts := strings.SplitN(key, policyKeySeparator, 3)
	for len(parts) < 3 {
		parts = append(parts, "")
	}
	return parts[0], parts[1], parts[2]
}

// Validate checks a single policy's internal consistency (config-load time, no spec/provider context).
func (p CrossValidationPolicy) Validate() error {
	// Enabled mandates CV; ForbidCallerCV forbids it. A policy that does both is self-contradictory, so
	// reject it at load rather than silently picking one (Resolve/ForbidsCallerCV guard against this too).
	if p.Enabled && p.ForbidCallerCV {
		return fmt.Errorf("enabled and forbid-caller-cv are mutually exclusive: a policy cannot both mandate and forbid cross-validation")
	}
	for name, b := range map[string]Bound{
		"max-participants":    p.MaxParticipants,
		"agreement-threshold": p.AgreementThreshold,
		"min-groups":          p.MinGroups,
	} {
		if b.Participants != "" && name != "max-participants" {
			return fmt.Errorf(`%s cannot be %q: only max-participants accepts "primary" or "all"`, name, b.Participants)
		}
		if b.Floor != nil && *b.Floor < 1 {
			return fmt.Errorf("%s floor must be >= 1, got %d", name, *b.Floor)
		}
		if b.Cap != nil && *b.Cap < 1 {
			return fmt.Errorf("%s cap must be >= 1, got %d", name, *b.Cap)
		}
		if b.Floor != nil && b.Cap != nil && *b.Floor > *b.Cap {
			return fmt.Errorf("%s floor %d cannot exceed cap %d", name, *b.Floor, *b.Cap)
		}
	}
	// An ENABLED policy forces cross-validation even with no caller headers, so its no-caller resolved
	// shape must be satisfiable on its own. Compute that shape with the same resolveKnob logic Resolve
	// uses and reject if agreement-threshold or min-groups would exceed max-participants — otherwise
	// Resolve would silently clamp them down, violating "floor = operator minimum". (A disabled policy
	// never resolves on its own, so this does not apply.)
	//
	// max-participants: primary/all (MAG-2783) has not been resolved to a count yet at this point —
	// Validate runs at config-load, before any endpoint's provider counts are known — so noCallerMax
	// below would read a meaningless default (3) rather than the real "however many providers" value.
	// The checks that depend on it are skipped for such a policy, deferring the feasibility judgment to
	// runtime (the same place an ordinary numeric max-participants that exceeds the configured primaries
	// has always been judged: the boot-time advisory and the per-request capacity guard, never a
	// config-load error — see validateCrossValidationFleet).
	if p.Enabled {
		noCallerThreshold := resolveKnob(0, false, p.AgreementThreshold, defaultEnabledAgreementThreshold)
		noCallerMinGroups := resolveKnob(0, false, p.MinGroups, defaultEnabledMinGroups)
		if p.PerGroupQuorum && noCallerMinGroups <= 1 {
			return fmt.Errorf("per-group-quorum requires min-groups > 1, but min-groups resolves to %d", noCallerMinGroups)
		}
		if p.MaxParticipants.Participants == "" {
			noCallerMax := resolveKnob(0, false, p.MaxParticipants, defaultEnabledMaxParticipants)
			if noCallerThreshold > noCallerMax {
				return fmt.Errorf("agreement-threshold resolves to %d with no caller but max-participants resolves to %d; an enabled policy must be satisfiable without caller headers (raise max-participants or lower agreement-threshold)", noCallerThreshold, noCallerMax)
			}
			if noCallerMinGroups > noCallerMax {
				return fmt.Errorf("min-groups resolves to %d with no caller but max-participants resolves to %d; an enabled policy must be satisfiable without caller headers (raise max-participants or lower min-groups)", noCallerMinGroups, noCallerMax)
			}
			// Per-group quorum needs real diversity AND room for each group to reach its own internal
			// quorum: min-groups > 1 (checked above) and max-participants >= min-groups * agreement-threshold.
			// Reject a self-contradictory per-group policy at config-load rather than letting every
			// request fail group-quorum-unmet at runtime.
			if p.PerGroupQuorum {
				if needed := noCallerMinGroups * noCallerThreshold; needed > noCallerMax {
					return fmt.Errorf("per-group-quorum needs max-participants >= min-groups * agreement-threshold (%d * %d = %d) but max-participants resolves to %d; raise max-participants or lower min-groups/agreement-threshold", noCallerMinGroups, noCallerThreshold, needed, noCallerMax)
				}
			}
		}
	}
	return nil
}
