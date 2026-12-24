package common

import (
	"sync"
	"sync/atomic"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// A chain's error policy (PRD PER-CHAIN-ERROR-CLASSIFICATION §7 Step 1; MAG-5606): its effective
// `errors` section, as spec expansion resolved it (spectypes.MergeErrorsSections), with the chain's
// own verdicts. The registry stays the router's: its maps are filled at init and read without a lock,
// and registerError refuses a second definition of a name, so a verdict a chain defines in its spec
// lives here, per chain, never in errorRegistry. A row naming a registered verdict resolves to the
// router's own *RouterError, the one its logic compares by identity (IsBlockNotAvailableError,
// rywReplyIsAlreadyKnown, writeCutOffs, callersMistake).
//
// The router registers one policy per chain at boot, before it serves (staticspec), and reads it on
// every reply. A policy is counted beside the code rows from the first day (shadow, CompareAtFamilyStage)
// and acts only from the stage the router setting names (MAG-5609), and only when every spec source
// the router loaded is pinned to one commit (PRD §5.4, invariant 6).

// ChainErrorPolicy is one chain's error policy.
type ChainErrorPolicy struct {
	chainID string
	section *spectypes.ErrorsSection
	mayAct  bool
	own     map[string]*RouterError
}

// NewChainErrorPolicy is chainID's policy from its effective section. mayAct says the section came
// from spec sources that are all pinned (PRD §5.4, staticspec.SpecCatalog.RowsMayAct): only such a
// policy may act, at the stage the router setting names. It is
// nil for a chain whose section can't be a policy (spectypes.ErrorsSection.Usable), the refused one
// included, and for one with no rows and no shapes: such a chain runs on the router's own rules.
func NewChainErrorPolicy(chainID string, section *spectypes.ErrorsSection, mayAct bool) *ChainErrorPolicy {
	if !section.Usable() || section.Refused() || (len(section.Rows) == 0 && len(section.Shapes) == 0) {
		return nil
	}
	policy := &ChainErrorPolicy{chainID: chainID, section: section, mayAct: mayAct, own: map[string]*RouterError{}}
	for _, row := range section.Rows {
		if row == nil || row.Disabled || row.Error == "" {
			continue
		}
		if _, registered := RouterErrorByName(row.Error); registered {
			continue
		}
		if _, defined := policy.own[row.Error]; defined {
			continue // one class per name in a chain's rows (spectypes.GraphErrorTwoClasses)
		}
		policy.own[row.Error] = chainOwnVerdict(row.Error, row.Class, row.EffectiveReason())
	}
	return policy
}

// ChainID is the chain the policy is for.
func (p *ChainErrorPolicy) ChainID() string {
	if p == nil {
		return ""
	}
	return p.chainID
}

// Section is the chain's effective `errors` section; nil for a nil policy.
func (p *ChainErrorPolicy) Section() *spectypes.ErrorsSection {
	if p == nil {
		return nil
	}
	return p.section
}

// MayAct reports whether the policy came from spec sources that are all pinned, the only kind that
// may act (PRD §5.4). The stage decides whether it does (ActsOn).
func (p *ChainErrorPolicy) MayAct() bool { return p != nil && p.mayAct }

// Shapes are the chain's effective shapes, its imports' included whatever "inherit" says (§2.1).
func (p *ChainErrorPolicy) Shapes() []*spectypes.ErrorShape {
	if p == nil {
		return nil
	}
	return p.section.Shapes
}

// OwnVerdicts are the chain's own verdicts, the ones its rows define with a class: none of them is
// in the registry.
func (p *ChainErrorPolicy) OwnVerdicts() map[string]*RouterError {
	if p == nil {
		return nil
	}
	return p.own
}

// VerdictOf is the verdict row gives: the router's own *RouterError when it names a registered one,
// the chain's own otherwise; nil for a row with no verdict (a success row).
func (p *ChainErrorPolicy) VerdictOf(row *spectypes.ErrorRow) *RouterError {
	if row == nil || row.Error == "" {
		return nil
	}
	if routerError, registered := RouterErrorByName(row.Error); registered {
		return routerError
	}
	if p == nil {
		return nil
	}
	return p.own[row.Error]
}

// Classify runs the order (PRD §3.2, ClassifyInOrderIn) on record with this policy's rows, a
// spec row's verdict resolved to the router's or the chain's own (VerdictOf). A nil policy is the
// router's own rules.
func (p *ChainErrorPolicy) Classify(scope ChainScope, record ErrorRecord, ctx ReplyContext) Verdict {
	verdict := ClassifyInOrderIn(p.Section(), scope, record, ctx)
	if verdict.Row != nil && verdict.RouterError == nil {
		verdict.RouterError = p.VerdictOf(verdict.Row)
	}
	return verdict
}

// chainOwnVerdict is a chain's own verdict, with the flags PRD §2.3 gives its class and reason
// (ClassFlags): an external verdict, the node's answer, never in the registry and never equal to
// another verdict under errors.Is (RouterError.Is).
func chainOwnVerdict(name, class, reason string) *RouterError {
	flags := ClassFlags(class, reason)
	return &RouterError{
		Name:                 name,
		Category:             CategoryExternal,
		SubCategory:          flags.SubCategory,
		Description:          "the chain's own verdict, defined in its lava-specs spec (" + class + reasonSuffix(reason) + ")",
		Retryable:            flags.Retryable,
		WriteAnswerForwarded: flags.WriteAnswerForwarded,
		Class:                class,
		Reason:               reason,
		chainOwn:             true,
	}
}

func reasonSuffix(reason string) string {
	if reason == "" {
		return ""
	}
	return " " + reason
}

// Flags are what the router does with a verdict of a class (PRD §2.3's last column).
type Flags struct {
	Retryable   bool
	SubCategory ErrorSubCategory
	// WriteAnswerForwarded: a write copy's reply with this verdict is the node's answer (C2, C3),
	// as the registered verdicts of those classes say (RouterError.WriteAnswerForwarded).
	WriteAnswerForwarded bool
}

// ClassFlags are the flags PRD §2.3 gives a chain's own verdict of class and reason: C2 not
// retryable; C3 retryable and not at fault, data_scope for not_found, pruned and behind,
// node_capability for limit, version and method_off; C4 the rate-limit flag; C5 retryable and at
// fault (an external retryable verdict, EndpointAtFault). The zero Flags for a class a row can't give.
func ClassFlags(class, reason string) Flags {
	switch class {
	case spectypes.ErrorClassC2:
		return Flags{WriteAnswerForwarded: true}
	case spectypes.ErrorClassC3:
		flags := Flags{Retryable: true, SubCategory: SubCategoryDataScope, WriteAnswerForwarded: true}
		switch reason {
		case spectypes.ErrorReasonLimit, spectypes.ErrorReasonVersion, spectypes.ErrorReasonMethodOff:
			flags.SubCategory = SubCategoryNodeCapability
		}
		return flags
	case spectypes.ErrorClassC4:
		return Flags{Retryable: true, SubCategory: SubCategoryRateLimit}
	case spectypes.ErrorClassC5:
		return Flags{Retryable: true}
	}
	return Flags{}
}

// ClassOfFlags is the rulebook class a registered verdict's flags give (PRD §2.3): C2 when it is not
// retryable, C3 when retryable on the data-scope or capability axis, C4 on the rate-limit flag, C5
// when the node is at fault; ok is false for flags no class gives (the unknown default, a retryable
// verdict the router doesn't blame the node for). A migrated verdict's rows give exactly this class
// while the router still carries it (PRD §4.1); the reason a C3 row gives is the one the verdict
// declares (RouterError.Reason), whichever axis its flags sit on.
func ClassOfFlags(routerError *RouterError) (string, bool) {
	switch {
	case routerError == nil || routerError == RouterErrorUnknown:
		return "", false
	case !routerError.Retryable:
		return spectypes.ErrorClassC2, true
	case routerError.SubCategory.IsDataScope() || routerError.SubCategory.IsNodeCapability():
		return spectypes.ErrorClassC3, true
	case routerError.SubCategory.IsRateLimit():
		return spectypes.ErrorClassC4, true
	case routerError.EndpointAtFault():
		return spectypes.ErrorClassC5, true
	}
	return "", false
}

var (
	chainErrorPolicies        atomic.Pointer[map[string]*ChainErrorPolicy]
	chainErrorPoliciesWriteMu sync.Mutex
)

// RegisterChainErrorPolicy records chainID's policy, nil for a chain on the router's own rules. The
// router's endpoints boot at once, one per interface, and each registers its chain's policy: the map
// is copied on write, so a reader never takes a lock.
func RegisterChainErrorPolicy(chainID string, policy *ChainErrorPolicy) {
	chainErrorPoliciesWriteMu.Lock()
	defer chainErrorPoliciesWriteMu.Unlock()
	next := map[string]*ChainErrorPolicy{}
	if current := chainErrorPolicies.Load(); current != nil {
		for id, existing := range *current {
			next[id] = existing
		}
	}
	if policy == nil {
		delete(next, chainID)
	} else {
		next[chainID] = policy
	}
	chainErrorPolicies.Store(&next)
}

// ChainErrorPolicyOf is chainID's policy, nil for a chain on the router's own rules.
func ChainErrorPolicyOf(chainID string) *ChainErrorPolicy {
	if registered := chainErrorPolicies.Load(); registered != nil {
		return (*registered)[chainID]
	}
	return nil
}

// ErrorRowMethod is an api's identity as a row's or shape's `methods` names it (PRD §2.2, §5.3): verb
// and route on REST ("POST /cosmos/tx/v1beta1/txs"), the api's name elsewhere (a JSON-RPC method, a
// gRPC service/method, a GraphQL root field). verb is the api collection's type.
func ErrorRowMethod(apiInterface, verb, name string) string {
	if apiInterface == spectypes.APIInterfaceRest && verb != "" {
		return verb + " " + name
	}
	return name
}
