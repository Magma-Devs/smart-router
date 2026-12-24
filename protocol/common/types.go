package common

// CrossValidationParams holds the cross-validation configuration parameters
// Note: Whether cross-validation is enabled is determined by the Selection type (CrossValidation),
// not by these parameters. These parameters only store the values when cross-validation is active.
type CrossValidationParams struct {
	MaxParticipants    int // Maximum number of providers to query
	AgreementThreshold int // Number of matching responses needed for consensus
	// MinGroups is the minimum number of distinct provider groups the agreeing responses must span.
	// 1 means no group-diversity requirement (the backwards-compatible default). Set by per-method
	// policy; there is no request header for it.
	MinGroups int
	// PerGroupQuorum upgrades the diversity requirement from "one cross-group consensus spanning MinGroups
	// groups" (the MinGroups default) to "each of MinGroups groups independently reaches its own internal
	// quorum of AgreementThreshold matching responses, and the per-group winners agree". Opt-in via
	// per-method policy; there is no request header for it. Implies selection front-loads
	// AgreementThreshold sessions per group (see GetSessionsOptions.PerGroupTarget).
	PerGroupQuorum bool
	// IncludeBackups is set when the policy's max-participants resolved from the "all" sentinel
	// (MAG-2783): selection must top up a primary-only shortfall from the backup tier, up to
	// MaxParticipants, rather than treating backups as the emergency-only fallback they are for every
	// other request. There is no request header for it; it is policy-only, like MinGroups.
	IncludeBackups bool
	// Groups, when not empty, are the only provider groups this request may ask: the caller's
	// router-cross-validation-groups header (MAG-6214). A provider of any other group is left out
	// of the request, and the capacity guard counts the providers of these groups alone. There is
	// no policy field for it; it is header-only.
	Groups []string
	// CompareField, when not empty, is the path of the one reply field this request compares, in place
	// of the whole reply: the caller's router-cross-validation-compare-field header (MAG-6645). It is
	// never set on a request an operator's policy cross-validates.
	CompareField string
	// FromCallerHeaders reports that the caller's cross-validation headers shaped this request: its
	// max-participants and agreement-threshold, its groups, or both. False for a request the operator's
	// policy alone cross-validates.
	FromCallerHeaders bool
	// WithoutCallerHeaders is, for a request FromCallerHeaders, the shape the operator's policy gives it
	// without those headers. It is nil when no enabled policy applies, so that without them the request
	// would not be cross-validated at all. The capacity guard reads it to tell a request its caller's
	// headers make impossible, which it refuses as the caller's to fix, from one the providers in
	// rotation cannot staff even for the operator's own policy (MAG-6223).
	WithoutCallerHeaders *CrossValidationParams
}

// DefaultCrossValidationParams are used when cross-validation is not enabled (Selection != CrossValidation)
var DefaultCrossValidationParams = CrossValidationParams{
	MaxParticipants:    1,
	AgreementThreshold: 1,
	MinGroups:          1,
}
