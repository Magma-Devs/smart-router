package rpcsmartrouter

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
	zerolog "github.com/rs/zerolog"
)

// verification_end is the one line written when a listener's startup verification ends, at every
// log level. docs/VERIFICATION-END-EVENT.md is its contract: readers parse it by schema, so a change
// they would have to know about bumps verificationEndSchema and the document together.
const (
	verificationEndEvent  = "verification_end"
	verificationEndSchema = 1
	// The run the event reports: the verification of a listener's providers before it serves.
	verificationTriggerStartup = "startup"
)

// What startup verification left a provider.
const (
	providerVerdictAdmitted = "admitted"
	providerVerdictRefused  = "refused"
)

// A provider's tier as the event names it: primary or backup, as config_effective names them.
var verificationEndTierNames = map[reverifyTier]string{
	reverifyTierStatic: "primary",
	reverifyTierBackup: "backup",
}

// The serving tier the run leaves the listener on, as smartrouter_endpoint_serving_tier publishes it.
var servingTierNames = map[int]string{
	metrics.ServingTierPrimary:  "primary",
	metrics.ServingTierDegraded: "degraded",
	metrics.ServingTierDark:     "dark",
}

// providerRun is one provider's verification: how long it took, what it was admitted for, and the
// error that refused it.
type providerRun struct {
	duration  time.Duration
	admission chainlib.ProviderAdmission
	err       error
}

// verificationRun collects what each provider's verification found, for the run's event.
type verificationRun struct {
	mu        sync.Mutex
	providers map[*routersession.RPCStaticProviderEndpoint]providerRun
}

func (r *verificationRun) record(p *routersession.RPCStaticProviderEndpoint, run providerRun) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.providers == nil {
		r.providers = map[*routersession.RPCStaticProviderEndpoint]providerRun{}
	}
	r.providers[p] = run
}

func (r *verificationRun) of(p *routersession.RPCStaticProviderEndpoint) providerRun {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.providers[p]
}

// bootValidator verifies one provider at startup over the network, recording what it was admitted
// for. A failure that costs one service returns nil: the provider stays, minus that service
// (MAG-3326). With run, it also records the provider's verification for verification_end.
func bootValidator(
	chainParser chainlib.ChainParser,
	recordAdmission func(*routersession.RPCStaticProviderEndpoint, chainlib.ProviderAdmission) bool,
	run *verificationRun,
) func(context.Context, *routersession.RPCStaticProviderEndpoint) error {
	return func(ctx context.Context, p *routersession.RPCStaticProviderEndpoint) error {
		start := time.Now()
		// A refused provider's admission is the pass that refused it, as chainlib.FailedPass reads it.
		admission, err := validateProviderCollections(ctx, p, chainParser, BootValidateTimeout)
		run.record(p, providerRun{duration: time.Since(start), admission: admission, err: err})
		if err != nil {
			return err
		}
		if recordAdmission != nil {
			recordAdmission(p, admission)
		}
		return nil
	}
}

// verifyProvidersAtStartup verifies both configured tiers of a listener, static then backup, and
// writes the run's verification_end. It returns each tier's failures as validateProviderTier does.
func verifyProvidersAtStartup(
	ctx context.Context,
	static, backup []*routersession.RPCStaticProviderEndpoint,
	rpcEndpoint *routersession.RPCEndpoint,
	chainParser chainlib.ChainParser,
	recordAdmission func(*routersession.RPCStaticProviderEndpoint, chainlib.ProviderAdmission) bool,
) (
	failedStatic map[*routersession.RPCStaticProviderEndpoint]error, failedStaticOrdered []*routersession.RPCStaticProviderEndpoint,
	failedBackup map[*routersession.RPCStaticProviderEndpoint]error, failedBackupOrdered []*routersession.RPCStaticProviderEndpoint,
) {
	start := time.Now()
	run := &verificationRun{}
	validate := bootValidator(chainParser, recordAdmission, run)
	failedStatic, failedStaticOrdered = validateProviderTier(ctx, static, rpcEndpoint, chainParser, reverifyTierStatic, validate, recordAdmission)
	failedBackup, failedBackupOrdered = validateProviderTier(ctx, backup, rpcEndpoint, chainParser, reverifyTierBackup, validate, recordAdmission)
	utils.LogEvent(verificationEndEvent, newVerificationEnd(rpcEndpoint, time.Since(start), run, []verificationEndTier{
		{tier: reverifyTierStatic, providers: static, failed: failedStatic},
		{tier: reverifyTierBackup, providers: backup, failed: failedBackup},
	}))
	return failedStatic, failedStaticOrdered, failedBackup, failedBackupOrdered
}

// verificationEndTier is one tier as the run left it: every configured provider, and the ones it refused.
type verificationEndTier struct {
	tier      reverifyTier
	providers []*routersession.RPCStaticProviderEndpoint
	failed    map[*routersession.RPCStaticProviderEndpoint]error
}

// verificationEnd is the event's fields. Every one is the router's own: the listener's chain and
// interface, a provider's configured name, a check's name from the spec, a name from a fixed list,
// a url's fingerprint, a count. No url, error text or reply is among them.
type verificationEnd struct {
	chain             string
	apiInterface      string
	duration          time.Duration
	servingTier       string
	primaryConfigured int
	primaryAdmitted   int
	backupConfigured  int
	backupAdmitted    int
	checksFailed      int
	providers         verificationEndProviders
}

func newVerificationEnd(rpcEndpoint *routersession.RPCEndpoint, duration time.Duration, run *verificationRun, tiers []verificationEndTier) *verificationEnd {
	end := &verificationEnd{chain: rpcEndpoint.ChainID, apiInterface: rpcEndpoint.ApiInterface, duration: duration}
	// serving counts the admitted providers the serving tier counts: not one admitted only on urls
	// held for checks that decided nothing (ServesOnlyUndecided, MAG-6424).
	admitted, serving := map[reverifyTier]int{}, map[reverifyTier]int{}
	for _, tier := range tiers {
		for _, p := range tier.providers {
			got := run.of(p)
			provider := newVerificationEndProvider(p, tier.tier, got, tier.failed[p])
			if provider.verdict == providerVerdictAdmitted {
				admitted[tier.tier]++
				if !got.admission.ServesOnlyUndecided() {
					serving[tier.tier]++
				}
			}
			for _, check := range provider.checks {
				if !check.Passed {
					end.checksFailed++
				}
			}
			end.providers = append(end.providers, provider)
		}
		switch tier.tier {
		case reverifyTierStatic:
			end.primaryConfigured = len(tier.providers)
		case reverifyTierBackup:
			end.backupConfigured = len(tier.providers)
		}
	}
	end.primaryAdmitted, end.backupAdmitted = admitted[reverifyTierStatic], admitted[reverifyTierBackup]
	end.servingTier = servingTierNames[metrics.ServingTier(serving[reverifyTierStatic], serving[reverifyTierBackup])]
	return end
}

func (e *verificationEnd) MarshalZerologObject(event *zerolog.Event) {
	event.Str("event", verificationEndEvent).
		Int("schema", verificationEndSchema).
		Str("trigger", verificationTriggerStartup).
		Str("chain", e.chain).
		Str("api_interface", e.apiInterface).
		Int64("duration_ms", e.duration.Milliseconds()).
		Str("serving_tier", e.servingTier).
		Int("primary_configured", e.primaryConfigured).
		Int("primary_admitted", e.primaryAdmitted).
		Int("backup_configured", e.backupConfigured).
		Int("backup_admitted", e.backupAdmitted).
		Int("checks_failed", e.checksFailed).
		Array("providers", e.providers)
}

type verificationEndProviders []*verificationEndProvider

func (providers verificationEndProviders) MarshalZerologArray(array *zerolog.Array) {
	for _, p := range providers {
		array.Object(p)
	}
}

// verificationEndProvider is one provider's verdict.
type verificationEndProvider struct {
	id        string
	tier      string
	verdict   string
	refusedBy string // the check that refused the provider
	reason    string // why that check failed
	duration  time.Duration
	urls      int
	refused   []string // fingerprints of the urls the router builds nothing for
	held      []string // fingerprints of the urls held out of rotation
	services  []chainlib.RefusedService
	checks    []verificationEndCheck
}

func newVerificationEndProvider(p *routersession.RPCStaticProviderEndpoint, tier reverifyTier, run providerRun, refusal error) *verificationEndProvider {
	provider := &verificationEndProvider{id: p.Name, tier: verificationEndTierNames[tier], verdict: providerVerdictAdmitted, duration: run.duration}
	if refusal != nil {
		provider.verdict = providerVerdictRefused
		provider.refusedBy = chainlib.FailedCheck(refusal)
		provider.reason = chainlib.FailureReason(refusal)
	}
	admission := run.admission
	verified := admission.Verified()
	for index := 0; verified; index++ {
		url, ok := admission.URLAt(index)
		if !ok {
			break
		}
		provider.urls++
		switch {
		case admission.URLRefused(index):
			provider.refused = appendNew(provider.refused, metrics.URLFingerprint(url.Url))
		case admission.URLHeld(index):
			provider.held = appendNew(provider.held, metrics.URLFingerprint(url.Url))
		}
	}
	provider.services = admission.Refused()
	for _, verdict := range admission.CheckVerdicts() {
		check := verificationEndCheck{CheckVerdict: verdict}
		for _, index := range verdict.FailedURLs {
			if url, ok := admission.URLAt(index); ok {
				check.failedURLs = appendNew(check.failedURLs, metrics.URLFingerprint(url.Url))
			}
		}
		provider.checks = append(provider.checks, check)
	}
	return provider
}

func (p *verificationEndProvider) MarshalZerologObject(event *zerolog.Event) {
	event.Str("id", p.id).
		Str("tier", p.tier).
		Str("verdict", p.verdict)
	if p.verdict == providerVerdictRefused {
		event.Str("refused_by", p.refusedBy).
			Str("reason", p.reason)
	}
	event.Int64("duration_ms", p.duration.Milliseconds()).
		Int("urls", p.urls).
		Strs("urls_refused", nonNil(p.refused)).
		Strs("urls_held", nonNil(p.held)).
		Array("services_refused", verificationEndServices(p.services)).
		Array("checks", verificationEndChecks(p.checks))
}

// appendNew appends a fingerprint once: a url the config lists twice (a base and an archive
// entry) is one url.
func appendNew(fingerprints []string, fingerprint string) []string {
	if slices.Contains(fingerprints, fingerprint) {
		return fingerprints
	}
	return append(fingerprints, fingerprint)
}

func nonNil(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

type verificationEndServices []chainlib.RefusedService

func (services verificationEndServices) MarshalZerologArray(array *zerolog.Array) {
	for _, s := range services {
		array.Object(verificationEndService(s))
	}
}

type verificationEndService chainlib.RefusedService

func (s verificationEndService) MarshalZerologObject(event *zerolog.Event) {
	event.Str("service", s.Service).Str("check", s.Check)
}

// verificationEndCheck is one check of a provider, over every url that ran it.
type verificationEndCheck struct {
	chainlib.CheckVerdict
	failedURLs []string
}

type verificationEndChecks []verificationEndCheck

func (checks verificationEndChecks) MarshalZerologArray(array *zerolog.Array) {
	for _, c := range checks {
		array.Object(c)
	}
}

func (c verificationEndCheck) MarshalZerologObject(event *zerolog.Event) {
	event.Str("check", c.Name).
		Str("addon", c.Addon).
		Str("extension", c.Extension)
	if c.Passed {
		event.Str("result", "pass")
		return
	}
	event.Str("result", "fail").
		Str("reason", c.Reason).
		Str("severity", c.Severity).
		Strs("urls", c.failedURLs)
}
