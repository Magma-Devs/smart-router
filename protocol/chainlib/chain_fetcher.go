package chainlib

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"mime"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/cacheformat"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/parser"
	"github.com/magma-Devs/smart-router/protocol/performance"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/sigs"
	"google.golang.org/grpc/codes"
)

const (
	ChainFetcherHeaderName = "X-Router-Provider"
)

type ChainFetcher struct {
	endpoint      *routersession.RPCProviderEndpoint
	chainRouter   ChainRouter
	nodeUrlRouter NodeUrlRouterFactory
	chainParser   ChainParser
	cache         performance.CacheBackend
	latestBlock   int64
}

func (cf *ChainFetcher) FetchEndpoint() routersession.RPCProviderEndpoint {
	return *cf.endpoint
}

// skipVerification is the single gate deciding whether a verification runs for a node-url.
// Two independent sources can suppress it: the per-node-url skip-verifications config (with
// its "*" wildcard), and the process-wide --skip-all-verifications flag. Everything that
// acts on behalf of a verification must go through here — including needsLatestBlock, so a
// suppressed verification cannot drag the latest-block probe out to the upstream anyway.
func skipVerification(url common.NodeUrl, name string) bool {
	return SkipAllVerifications || url.ShouldSkipVerification(name)
}

// verificationsForNodeUrl drops the base collection's verifications for a url that
// has opted out of serving it (NodeUrl.StandaloneAddons).
//
// GetVerifications always adds the empty addon to whatever a url declares, so an
// add-on node runs the base collection's verifications too. That is right when the
// add-on EXTENDS the base surface and wrong when it REPLACES it: Acala's base
// chain-id verification fires a Substrate chain_getBlockHash, which an EVM-only
// node answers with -32601, and an omitted severity in a spec means Fail — so one
// inherited verification excluded the provider (MAG-3296).
//
// This runs BEFORE needsLatestBlock for the same reason the skip filter does: a
// verification that is not going to run must not drag a head probe out to the
// upstream on its way past.
//
// Filtering here rather than inside GetVerifications keeps the parser's signature
// free of node-url concerns — and dropping Addon=="" containers afterwards is
// exactly equivalent to never having appended the empty addon.
func verificationsForNodeUrl(url common.NodeUrl, verifications []VerificationContainer) []VerificationContainer {
	if url.ServesBaseCollection() {
		return verifications
	}
	kept := make([]VerificationContainer, 0, len(verifications))
	for _, verification := range verifications {
		if verification.Addon == "" {
			utils.FormatDebug("skipping base-collection verification for a standalone-addons url",
				utils.LogAttr("verification", verification.Name),
				utils.LogAttr("endpoint", metrics.NodeLogName("", url.Url)),
				utils.LogAttr("addons", url.Addons),
			)
			continue
		}
		kept = append(kept, verification)
	}
	return kept
}

// inCostOrder sorts a url's checks by what failing one costs, keeping the spec's order
// among equals: first the checks that refuse the url (a basic check, or an add-on check
// the spec made Fail), then the ones that refuse one service, then the Warnings.
// GetVerifications lists a url's add-on checks before the base collection's, and one
// deadline covers the url's whole pass: a debug check that hung until it ran out left
// chain-id unrun, and the url was refused for it (MAG-3950).
func inCostOrder(verifications []VerificationContainer) []VerificationContainer {
	ordered := slices.Clone(verifications)
	slices.SortStableFunc(ordered, func(x, y VerificationContainer) int { return costRank(x) - costRank(y) })
	return ordered
}

// costRank is what failing a check costs: 0 the url, 1 one service, 2 nothing.
func costRank(verification VerificationContainer) int {
	severity := EffectiveSeverity(verification)
	switch {
	case severity == spectypes.ParseValue_Warning:
		return 2
	case refusedServiceFor(verification) == "" || severity == spectypes.ParseValue_Fail:
		return 0
	}
	return 1
}

// needsLatestBlock reports whether any verification that will ACTUALLY RUN for this
// node-url depends on the chain head, and therefore whether Validate has to spend a
// FetchLatestBlockNum relay against the upstream before verifying.
//
// Skipped verifications are excluded deliberately. The latest-block fetch is a real
// relay: it retries 3x back-to-back and, in Validate, a failure aborts the whole
// provider. Letting a configured-away verification pull it in meant skip-verifications
// did not actually stop the router from probing the node — an upstream that rate-limits
// the burst still got its provider demoted with every verification skipped.
func needsLatestBlock(url common.NodeUrl, verifications []VerificationContainer) bool {
	for _, v := range verifications {
		if skipVerification(url, v.Name) {
			continue
		}
		if verificationNeedsHead(v) {
			return true
		}
	}
	return false
}

// verificationNeedsHead reports whether a verification measures a distance from the chain head:
// it has no expected value and a LatestDistance, and so cannot run without a head. needsLatestBlock
// asks it of the verifications that will run; a url's pass asks it of each one when the head read
// failed.
func verificationNeedsHead(v VerificationContainer) bool {
	return v.Value == "" && v.LatestDistance != 0
}

// comparesValue reports whether a verification compares the node's answer with the spec's value:
// any value but "*" (a valid answer is enough) and the height a GET_BLOCK_BY_NUM check fetches.
func comparesValue(v VerificationContainer) bool {
	return v.Value != "*" && v.Value != "" && v.ParseDirective.FunctionTag != spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM
}

// stopValidateRetries reports whether a failed attempt should end Validate's zero-delay
// retry budget early. The budget exists for a cold-booting node; a rate-limited attempt
// is different in kind — the extra requests land inside the same limiter window and only
// add to the load that produced the 429. It reads a rate limit the way admission does, so
// a gRPC 429 that survives only in the status text stops the burst too.
func stopValidateRetries(err error) bool {
	return err == nil || IsRateLimitFailure(err) || noMethodDefinition(err)
}

// noMethodDefinition reports a check that could not run because no provider of the chain has given
// the router a definition of the gRPC method it calls (routersession.ErrNoMethodDescriptor). It is
// no verdict on the node but an inconclusive check, and costs what its failure would cost, no more
// (admit, MAG-5134): a basic check, or an add-on check the spec made mandatory, holds the url out of
// rotation (ProviderAdmission.HoldsURL), and any other add-on check refuses only its add-on on the
// url, as not run. Asking again in the same pass cannot help, so it also ends the retries.
func noMethodDefinition(err error) bool {
	return errors.Is(err, routersession.ErrNoMethodDescriptor)
}

// IsWebSocketURL reports whether a node url is dialed as a websocket, as verification
// reads it. A gRPC host:port does not parse as a url and is not one. The publisher of
// the websocket part (refusalsOf in rpcsmartrouter) reads urls through it too, so the
// two cannot drift.
func IsWebSocketURL(rawURL string) bool {
	isWs, err := IsUrlWebSocket(rawURL)
	return err == nil && isWs
}

// rateLimitTextSignatures covers the one transport where no status code exists to check.
//
// Every HTTP-family transport reaches us as common.StatusCodeError429 — ValidateStatusCodes
// mints it, each proxy propagates it as Format's cause, so Unwrap survives and errors.Is
// below is the real check. gRPC is different in kind: there is no HTTP status in the error at
// all. grpc-go reports codes.Unavailable and the vendor's 429 survives only inside the status
// description, so there is nothing structural to match on.
//
// Verbatim from a production failure. Keep this list minimal — a new entry here is usually a
// signal that some path is discarding a typed error, which is worth fixing at the source
// instead.
var rateLimitTextSignatures = []string{
	"429 (Too Many Requests)", // grpc transport: no status code, only the status description
}

// IsRateLimitFailure reports whether a failure was the upstream refusing us for asking too
// fast, rather than the upstream being unable to serve what it declares. Such a failure says
// nothing about the node: callers back off and must not refuse or demote on it. A server's HTTP/2
// ENHANCE_YOUR_CALM is one too (common.RefusedForRate): it has no status, so a head read cut off by
// it was charged as a failed check and the url refused, where a 429 throttles it (MAG-5866).
func IsRateLimitFailure(err error) bool {
	if err == nil {
		return false
	}
	if common.RefusedForRate(err) {
		return true
	}
	msg := err.Error()
	for _, sig := range rateLimitTextSignatures {
		if strings.Contains(msg, sig) {
			return true
		}
	}
	return false
}

// Checks a provider can fail that are not a spec verification by name. A spec
// verification fails under its own name (chain-id, pruning, ...).
const (
	CheckLatestBlock      = "latest-block"
	CheckUnsupportedAddon = "unsupported-addon"
	CheckConnect          = "connect"
	// CheckConfig is a provider whose configured urls cannot work as given: no
	// http(s) url.
	CheckConfig = "config"
	// CheckMissingURL is a part the provider has no node url for: a websocket url on
	// a chain that subscribes (MissingWebsocket). Nothing ran; no retry can fix it.
	CheckMissingURL = "missing-url"
	// CheckNotRun is a check its pass never started, because the provider's
	// verification deadline had passed, or an add-on or extension check that could
	// not run because no provider of the chain has given a definition of the method
	// it calls (MAG-5134, R&D rule 7). It says nothing about the check itself.
	CheckNotRun = "not-run"
)

// VerificationFailure carries which check a provider failed, so the router can
// publish it as a metric label instead of leaving it in the error text.
type VerificationFailure struct {
	Check string
	Err   error
}

func (e *VerificationFailure) Error() string { return e.Err.Error() }
func (e *VerificationFailure) Unwrap() error { return e.Err }

// FailedCheck returns the check a validation error was charged to, or "" when the
// error does not carry one.
func FailedCheck(err error) string {
	var vf *VerificationFailure
	if errors.As(err, &vf) {
		return vf.Check
	}
	return ""
}

// chargedTo is err charged to check, unless it already names one: a check that
// never ran because the head read failed is a latest-block failure, not its own.
func chargedTo(check string, err error) error {
	if FailedCheck(err) != "" {
		return err
	}
	return &VerificationFailure{Check: check, Err: err}
}

// Warning is one Warning-severity check a provider is failing, and the service it
// covers ("" for a basic check). It switches nothing off (MAG-3950).
type Warning struct {
	Service string
	Check   string
}

// RefusedService is one service a provider was refused, and the check that refused it.
type RefusedService struct {
	Service string
	Check   string
}

// admissionKey identifies one refused service on one node url. A comparable
// struct rather than a joined string: the join needed a NUL sentinel, which is
// an invariant every reader has to re-verify.
type admissionKey struct {
	url          string
	internalPath string
	service      string
}

// ProviderAdmission records what a provider's node urls failed to verify, so a
// failure costs the narrowest thing that owns it: one service on one url
// (MAG-3326), else that url, else the internal path that url served — and the
// whole provider only when no path it serves has a url left (MAG-4214). Positions
// are into the list the pass verified: the urls the router dials, the generated
// per-path ones included. RefusesURL answers for a url by value, so a caller
// holding the configured list does not depend on those positions.
//
// "Service" is a name as it appears in NodeUrl.Addons, which mixes add-on and
// extension names — the router's own config makes no distinction, and neither
// does Endpoint.Addons/.Extensions, both of which are built from that one list.
//
// A failure that was only a rate limit refuses nothing: it says nothing about the
// node. It is held apart (Throttled) so re-verification can keep what it knew, and so
// is a service check the deadline cut off. A basic check the deadline cut off still
// refuses its url, but it is no strike (URLRefusalRan).
//
// Empty means everything a url declared was admitted.
type ProviderAdmission struct {
	// Each refused service maps to the check that refused it.
	refused           map[admissionKey]string
	refusedURLs       map[int]error
	throttledServices map[admissionKey]struct{}
	throttledURLs     map[int]error
	// The url at each throttled position, so the verdicts on its services can be
	// kept too: a pass that could not ask a url re-checked none of its services.
	throttledURLAt map[int]common.NodeUrl
	throttle       error
	// warned are the failed checks whose severity is Warning, and unsettled the ones
	// a rate limit or the deadline kept from answering, which keep what the last pass
	// knew. Neither switches anything off (MAG-3950).
	warned    map[warningKey]struct{}
	unsettled map[warningKey]struct{}
	// heldURLs are the node urls, by position, admitted while a check that would cost something
	// could not run for want of a method definition, with the checks (MAG-5134). The router builds
	// their endpoints held out of rotation (routersession.EndpointDisableVerificationInconclusive).
	heldURLs map[int][]string
	// keptUndecided are the held node urls, by position, whose hold this admission kept from an
	// earlier one that held them only for checks that decided nothing (keepHoldOf): this pass asked
	// them nothing that decides (a rate limit, a check the deadline cut off), so they read as held as
	// that one read them (URLHeldUndecided, MAG-6424).
	keptUndecided map[int]struct{}
	// pass is every verdict the admission was computed from, per node url by position.
	// A retry re-runs only the checks it is due for and keeps the rest from it
	// (ValidateCollectionsAgain). Nil when no pass ran: a test's or a config error's.
	pass []nodeUrlOutcome
	// urls is the list the pass verified, by position; nil for an admission no pass
	// produced (every url admitted).
	urls []common.NodeUrl
}

// CheckID names one verification value of a spec: its verification's name, and the
// add-on and extension the value covers. ETH1's pruning is four of them: the base
// one, archive, trace, and trace's archive. The zero CheckID is the whole pass, what a
// retry re-runs for a provider whose pass gave no verdicts to keep. A url that could
// not be dialed, or that the pass left out for its hold-off, has no verdicts to keep
// either, but only that url: its retry is its dial, CheckID{Name: CheckConnect}, which
// no check of another url answers to.
type CheckID struct {
	Name      string
	Addon     string
	Extension string
}

// WholePass reports whether id is the whole pass rather than one check.
func (id CheckID) WholePass() bool { return id == CheckID{} }

func checkIDOf(verification VerificationContainer) CheckID {
	return CheckID{Name: verification.Name, Addon: verification.Addon, Extension: verification.Extension}
}

// refusedPass is a provider's refusal, carrying the pass that refused it, so a retry
// of a provider out of the pairing can re-run only what failed (FailedPass).
type refusedPass struct {
	admission ProviderAdmission
	err       error
}

func (e *refusedPass) Error() string { return e.err.Error() }
func (e *refusedPass) Unwrap() error { return e.err }

// FailedPass is the pass that refused a provider, when err is such a refusal.
func FailedPass(err error) (ProviderAdmission, bool) {
	var refusal *refusedPass
	if errors.As(err, &refusal) {
		return refusal.admission, true
	}
	return ProviderAdmission{}, false
}

// Verified reports whether the admission comes from a verification pass, so it has
// verdicts a retry can keep (ValidateCollectionsAgain) and checks to retry (Retries).
func (a ProviderAdmission) Verified() bool { return a.pass != nil }

// Rerun is the admission of only the checks this pass ran, as if every verdict it kept
// from an earlier pass had passed: what a counter of failed check runs counts. A pass
// that ran every check is its own Rerun.
func (a ProviderAdmission) Rerun() ProviderAdmission {
	kept := false
	for _, outcome := range a.pass {
		kept = kept || slices.ContainsFunc(outcome.checks, func(c checkOutcome) bool { return c.kept })
	}
	if !kept {
		return a
	}
	outcomes := make([]nodeUrlOutcome, len(a.pass))
	for index, outcome := range a.pass {
		outcome.checks = slices.DeleteFunc(slices.Clone(outcome.checks), func(c checkOutcome) bool { return c.kept })
		outcomes[index] = outcome
	}
	rerun, _ := admit(outcomes, false)
	return rerun
}

// URLAsked reports whether this pass sent the node url at this position a request: it
// was dialed, or a check ran on it rather than keeping its verdict from an earlier pass.
// A url left out because it is held off (ErrNotAskedHeldOff), or one a retry kept whole
// without dialing, was not. A verdict the url took from another url of its provider
// (checkedAt) says nothing either way: a url whose every check is one is only dialed, as a
// url with no checks is. Only a pass's admission knows; any other answers false.
func (a ProviderAdmission) URLAsked(index int) bool {
	if index >= len(a.pass) {
		return false
	}
	outcome := a.pass[index]
	if outcome.err != nil {
		return !errors.Is(outcome.err, ErrNotAskedHeldOff)
	}
	own := ownChecks(outcome.checks)
	return len(own) == 0 || slices.ContainsFunc(own, func(c checkOutcome) bool { return !c.kept })
}

// URLRefusalRan reports whether this pass itself found what refuses the node url at this
// position: the url's checks could not be listed, or a check it ran this time, one that
// costs the url, failed. So did a check whose verdict the url took from another url of its
// provider that ran it this time (ranAtSibling, MAG-5861): it is refused on the same grace as
// that url. A url refused only by verdicts a retry kept from an earlier pass
// is not: that failure was already counted, and the url grace must not count it twice.
// Nor is one refused only by checks the deadline cut off, or a rate limit kept from
// answering: they decided nothing, so they are no strike, and a url serving keeps its
// place (MAG-3950). Nor is a url other than a websocket one that could not be dialed
// (CheckConnect, a gRPC url): a refused connection, a host that does not resolve, a dial the
// deadline cut off is a transport failure, which decided nothing about the node (Q156, C5). A
// re-verification keeps such a url as it was, as it keeps an http url whose checks met the same
// failure, and its provider's demote grace does not advance (RefusalRan, MAG-6424); the relays'
// own failure handling takes a url that does not answer out of selection. Boot, which reads no
// strikes, refuses it as before. A websocket url's failed dial is still a strike: no relay is
// sent to one, so nothing else takes a dead socket out (ticket 4505 finding 14).
func (a ProviderAdmission) URLRefusalRan(index int) bool {
	if index >= len(a.pass) {
		return true
	}
	outcome := a.pass[index]
	if outcome.err != nil {
		return FailedCheck(outcome.err) != CheckConnect || IsWebSocketURL(outcome.served.Url)
	}
	for _, check := range outcome.checks {
		if check.err == nil || keptFromEarlier(check) || inconclusive(check.err) || holdsUndecided(check) {
			continue
		}
		severity := EffectiveSeverity(check.verification)
		if severity != spectypes.ParseValue_Warning && (refusedServiceFor(check.verification) == "" || severity == spectypes.ParseValue_Fail) {
			return true
		}
	}
	return false
}

// urlKeptNothingRan reports whether this pass itself took the last service from the node
// url at this position: a url that serves only its add-ons, left with none (errKeepsNothing),
// one of them refused by a check it ran this time. Such a url is not refused as a url
// (URLRefusalRan answers for those), yet it serves nothing, and servingError counts it
// against its path as it does a refused one (MAG-5855). The same verdicts are no strike
// here as there: one a retry kept, one a rate limit or the deadline kept from answering,
// one that decided nothing and holds instead (holdsUndecided: no method definition, MAG-5134, or
// a check that decided nothing, MAG-5861, MAG-6424), and a Warning, which switches nothing off.
func (a ProviderAdmission) urlKeptNothingRan(index int) bool {
	if index >= len(a.pass) {
		return false
	}
	outcome := a.pass[index]
	if _, refused := a.refusedURLs[index]; refused || IsWebSocketURL(outcome.served.Url) {
		return false
	}
	if _, keep := a.AdmittedServices(outcome.served); keep {
		return false
	}
	for _, check := range outcome.checks {
		if check.err == nil || keptFromEarlier(check) || inconclusive(check.err) || holdsUndecided(check) ||
			EffectiveSeverity(check.verification) == spectypes.ParseValue_Warning {
			continue
		}
		if _, refused := a.refused[serviceKey(outcome.served, refusedServiceFor(check.verification))]; refused {
			return true
		}
	}
	return false
}

// RefusalRan reports whether this pass itself found what leaves one of the provider's
// node urls serving nothing: a refusal of the url (URLRefusalRan), or of the last service
// of a url that serves only its add-ons (urlKeptNothingRan). A provider refused only on
// verdicts a retry kept has failed no check this time, so its demote grace must not
// advance. Nor has one refused only on urls it could not dial, websocket ones aside: that
// decided nothing (URLRefusalRan).
func (a ProviderAdmission) RefusalRan() bool {
	if a.pass == nil {
		return true
	}
	for index := range a.refusedURLs {
		if a.URLRefusalRan(index) {
			return true
		}
	}
	for index := range a.pass {
		if a.urlKeptNothingRan(index) {
			return true
		}
	}
	return false
}

// Ran reports whether this pass ran a check of that name rather than keeping its verdict
// from an earlier pass. A check no single verification owns (connect, config) always
// ran, and so does every check of an admission that is no pass.
func (a ProviderAdmission) Ran(check string) bool {
	kept := false
	for _, outcome := range a.pass {
		for _, c := range outcome.checks {
			if c.verification.Name != check {
				continue
			}
			if !c.kept {
				return true
			}
			kept = true
		}
	}
	return !kept
}

// Retries is what a retry of this pass re-runs (MAG-3950), once each and sorted: every
// check that failed, or that a rate limit or the deadline kept from answering, and the
// dial of a url that could not be dialed, or that the pass did not ask because it is
// held off after a rate limit (ErrNotAskedHeldOff). That retry dials the url again, and
// runs its checks once it answers; the provider's other urls keep their verdicts, so a
// dead websocket url, or a url waiting out its hold-off, costs no re-run of the http
// checks that passed (MAG-4505). A Warning check is not retried: it switches nothing
// off, and the epoch re-runs it. Neither is an add-on name the spec does not define:
// the router reads its config once.
func (a ProviderAdmission) Retries() []CheckID {
	var ids []CheckID
	add := func(id CheckID) {
		if !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	for _, outcome := range a.pass {
		if outcome.err != nil {
			switch {
			case FailedCheck(outcome.err) == CheckUnsupportedAddon:
			case FailedCheck(outcome.err) == CheckConnect, errors.Is(outcome.err, ErrNotAskedHeldOff):
				add(CheckID{Name: CheckConnect})
			default:
				add(CheckID{})
			}
			continue
		}
		for _, check := range outcome.checks {
			if check.err != nil && EffectiveSeverity(check.verification) != spectypes.ParseValue_Warning {
				add(checkIDOf(check.verification))
			}
		}
	}
	slices.SortFunc(ids, func(x, y CheckID) int {
		return strings.Compare(x.Name+"\x00"+x.Addon+"\x00"+x.Extension, y.Name+"\x00"+y.Addon+"\x00"+y.Extension)
	})
	return ids
}

// FailedAs is the name a failure of id was charged to in this pass, when it is not id's
// own (MAG-5729): a check that measures from the node's head fails as latest-block when
// the head read failed, and that is the check the gauge and the logs name when this
// failure is the one they publish, while its retry re-runs the check by its own name
// (Retries). It describes the check, not the url: a url refused first under an earlier
// check is published under that one. Empty when the check did not fail, failed under its
// own name, or its verdict was inconclusive (a rate limit, or the deadline), which is
// never published as a failure, at every url.
func (a ProviderAdmission) FailedAs(id CheckID) string {
	if id.WholePass() || id.Name == CheckConnect {
		return ""
	}
	for _, outcome := range a.pass {
		for _, check := range outcome.checks {
			if check.err == nil || inconclusive(check.err) || checkIDOf(check.verification) != id {
				continue
			}
			if name := FailedCheck(check.err); name != "" && name != id.Name {
				return name
			}
		}
	}
	return ""
}

// warningKey is one Warning-severity check of one service of one node url.
type warningKey struct {
	admissionKey
	check string
}

// EffectiveSeverity is what a failed check costs (MAG-3950). A value whose spec sets
// no severity takes the default for where its check sits, which is what the router
// has always done: Fail for a basic check, PartialFail for an add-on or extension
// check. An explicit Fail on an add-on check makes the add-on mandatory: its failure
// takes the url out. PartialFail on a basic check has no smaller part to switch off,
// so it acts as Fail.
func EffectiveSeverity(verification VerificationContainer) spectypes.ParseValue_VerificationSeverity {
	switch verification.Severity {
	case spectypes.ParseValue_Warning, spectypes.ParseValue_Fail:
		return verification.Severity
	}
	if refusedServiceFor(verification) == "" {
		return spectypes.ParseValue_Fail
	}
	return spectypes.ParseValue_PartialFail
}

// refusedServiceFor returns the service a failed verification should be charged
// to, or "" when the failure belongs to no single service and costs the url.
//
// EXTENSION FIRST, and this is the whole correctness of the feature. A
// VerificationContainer carries both an Addon and an Extension, and the narrower
// one is what was actually probed:
//
//   - {Addon:"", Extension:"archive"} — every EVM and cosmos spec keys the archive
//     check this way, on the BASE collection. Charging it to Addon would find ""
//     and take the url-wide path, which is the motivating case of this whole
//     ticket: "attach an archive url to a healthy provider, fail the archive
//     check, lose the provider". Charging it to "archive" refuses archive and
//     keeps the rest.
//   - {Addon:"trace", Extension:"archive"} — ethereum's trace collection carries an
//     archive-scoped pruning value. What failed is the node's archive-ness, not its
//     trace support, so refusing "trace" would drop working traffic and leave the
//     failing archive extension advertised.
//   - {Addon:"debug", Extension:""} — an add-on with no extension scope; charge the
//     add-on.
//   - {Addon:"", Extension:""} — the base collection's own. Nothing narrower than
//     the url to charge it to.
func refusedServiceFor(verification VerificationContainer) string {
	if verification.Extension != "" {
		return verification.Extension
	}
	return verification.Addon
}

func serviceKey(url common.NodeUrl, service string) admissionKey {
	return admissionKey{url: url.Url, internalPath: url.InternalPath, service: service}
}

func (a *ProviderAdmission) fail(url common.NodeUrl, service, check string) {
	if a.refused == nil {
		a.refused = map[admissionKey]string{}
	}
	a.refused[serviceKey(url, service)] = check
}

// Refused lists each refused service once, with the check that refused it, sorted
// for a stable order. A service refused on several urls appears once.
func (a ProviderAdmission) Refused() []RefusedService {
	if len(a.refused) == 0 {
		return nil
	}
	seen := make(map[RefusedService]struct{}, len(a.refused))
	out := make([]RefusedService, 0, len(a.refused))
	for key, check := range a.refused {
		r := RefusedService{Service: key.service, Check: check}
		if _, dup := seen[r]; dup {
			continue
		}
		seen[r] = struct{}{}
		out = append(out, r)
	}
	slices.SortFunc(out, func(x, y RefusedService) int {
		if c := strings.Compare(x.Service, y.Service); c != 0 {
			return c
		}
		return strings.Compare(x.Check, y.Check)
	})
	return out
}

// RefusedURLChecks lists, once each and sorted, the checks that refused a node url.
func (a ProviderAdmission) RefusedURLChecks() []string {
	var checks []string
	for _, cause := range a.refusedURLs {
		check := FailedCheck(cause)
		if check == "" {
			check = "unknown"
		}
		if !slices.Contains(checks, check) {
			checks = append(checks, check)
		}
	}
	slices.Sort(checks)
	return checks
}

func (a *ProviderAdmission) warn(url common.NodeUrl, service, check string) {
	if a.warned == nil {
		a.warned = map[warningKey]struct{}{}
	}
	a.warned[warningKey{serviceKey(url, service), check}] = struct{}{}
}

// unsettle marks a Warning check this pass did not decide, and like a rate limit it
// makes re-verification keep what the last pass knew (KeepingThrottledFrom).
func (a *ProviderAdmission) unsettle(url common.NodeUrl, service, check string, cause error) {
	if a.unsettled == nil {
		a.unsettled = map[warningKey]struct{}{}
	}
	a.unsettled[warningKey{serviceKey(url, service), check}] = struct{}{}
	if a.throttle == nil {
		a.throttle = cause
	}
}

// Warnings lists each failing Warning-severity check once, sorted for a stable order.
// A check failing on several urls appears once.
func (a ProviderAdmission) Warnings() []Warning {
	if len(a.warned) == 0 {
		return nil
	}
	out := make([]Warning, 0, len(a.warned))
	for key := range a.warned {
		w := Warning{Service: key.service, Check: key.check}
		if !slices.Contains(out, w) {
			out = append(out, w)
		}
	}
	slices.SortFunc(out, func(x, y Warning) int {
		if c := strings.Compare(x.Service, y.Service); c != 0 {
			return c
		}
		return strings.Compare(x.Check, y.Check)
	})
	return out
}

func (a *ProviderAdmission) throttleService(url common.NodeUrl, service string, cause error) {
	if a.throttledServices == nil {
		a.throttledServices = map[admissionKey]struct{}{}
	}
	a.throttledServices[serviceKey(url, service)] = struct{}{}
	if a.throttle == nil {
		a.throttle = cause
	}
}

func (a *ProviderAdmission) refuseURL(index int, cause error) {
	if a.refusedURLs == nil {
		a.refusedURLs = map[int]error{}
	}
	a.refusedURLs[index] = cause
}

func (a *ProviderAdmission) holdURL(index int, checks []string) {
	if a.heldURLs == nil {
		a.heldURLs = map[int][]string{}
	}
	a.heldURLs[index] = slices.Clone(checks)
}

// keepHoldOf holds the node url at index as previous held it, for the same checks, and reads it as
// previous read it: held only for checks that decided nothing, or not (keptUndecided). A url previous
// did not hold is left as it is.
func (a *ProviderAdmission) keepHoldOf(previous ProviderAdmission, index int) {
	checks, held := previous.heldURLs[index]
	if !held {
		return
	}
	a.holdURL(index, checks)
	if previous.URLHeldUndecided(index) {
		if a.keptUndecided == nil {
			a.keptUndecided = map[int]struct{}{}
		}
		a.keptUndecided[index] = struct{}{}
	}
}

// dropHold lets the node url at index out of its hold.
func (a *ProviderAdmission) dropHold(index int) {
	delete(a.heldURLs, index)
	delete(a.keptUndecided, index)
}

// URLHeld reports whether the node url at this position is admitted but held out of rotation: a
// check that would cost it something could not run, for want of a method definition no provider of
// the chain has given (MAG-5134), or decided nothing (Q156: a 5xx, a timeout, a body that is not the
// protocol's shape, MAG-6424; first for a check asked outside a url's methods list, MAG-5861). It is
// asked only as a route's last url, and its replies are never cached.
func (a ProviderAdmission) URLHeld(index int) bool {
	_, held := a.heldURLs[index]
	return held
}

// AwaitsDefinition reports whether a check of this pass could not run for want of a method
// definition no provider of the chain has given, and cost something: a url it holds out of rotation
// (URLHeld), or a url's add-on service it refused (MAG-5134). The chain's retry loop verifies such a
// provider again as soon as the chain gains a definition. A url held only for undecided checks
// that decided nothing (MAG-5861, MAG-6424) awaits no definition: its retry comes on the backoff.
func (a ProviderAdmission) AwaitsDefinition() bool {
	for index, checks := range a.heldURLs {
		if !a.heldUndecidedOnly(index, checks) {
			return true
		}
	}
	for _, outcome := range a.pass {
		for _, check := range outcome.checks {
			if noMethodDefinition(check.err) && EffectiveSeverity(check.verification) != spectypes.ParseValue_Warning {
				return true
			}
		}
	}
	return false
}

// heldUndecidedOnly reports whether every check that holds the url at index is one that decided
// nothing (checkOutcome.undecided). A hold kept from an earlier admission, for a url this pass
// asked nothing that decides, is one when that admission read it so (keptUndecided); else it is
// not: this pass has no verdict to tell why it holds.
func (a ProviderAdmission) heldUndecidedOnly(index int, checks []string) bool {
	if _, kept := a.keptUndecided[index]; kept {
		return true
	}
	if index >= len(a.pass) {
		return false
	}
	for _, name := range checks {
		if !slices.ContainsFunc(a.pass[index].checks, func(check checkOutcome) bool { return check.undecided && check.verification.Name == name }) {
			return false
		}
	}
	return true
}

// HeldUndecidedURLs are the positions of the node urls this pass holds only for checks that decided
// nothing (MAG-5861, MAG-6424), sorted. Re-verification lets such a url keep the state
// it had (Q156), where boot holds it.
func (a ProviderAdmission) HeldUndecidedURLs() []int {
	var indices []int
	for index, checks := range a.heldURLs {
		if a.heldUndecidedOnly(index, checks) {
			indices = append(indices, index)
		}
	}
	slices.Sort(indices)
	return indices
}

// URLHeldUndecided reports whether this pass holds the node url at this position only for checks
// that decided nothing (HeldUndecidedURLs).
func (a ProviderAdmission) URLHeldUndecided(index int) bool {
	checks, held := a.heldURLs[index]
	return held && a.heldUndecidedOnly(index, checks)
}

// URLHold is the failure of the first check this pass holds the node url at this position for
// (URLHeld), in the order the url ran its checks; nil when the pass does not hold it. Whether the
// url answered is read from it, as from URLRefusal for a refused url: a url held for a check that
// met a transport failure or a timeout did not answer (MAG-4165, MAG-6424).
func (a ProviderAdmission) URLHold(index int) error {
	checks, held := a.heldURLs[index]
	if !held || index >= len(a.pass) {
		return nil
	}
	for _, check := range a.pass[index].checks {
		if check.err != nil && slices.Contains(checks, check.verification.Name) {
			return check.err
		}
	}
	return nil
}

// WithoutURLHolds lets the node urls at these positions back into rotation.
func (a ProviderAdmission) WithoutURLHolds(indices []int) ProviderAdmission {
	kept := a.WithoutURLRefusals(nil)
	for _, index := range indices {
		kept.dropHold(index)
	}
	return kept
}

// WithURLRefusalsOf keeps the node urls at these positions refused, for the cause previous refused
// them for, and drops this pass's hold on them: a url refused before, that a re-verification holds
// only for checks that decided nothing, keeps its state (Q156, MAG-5861, MAG-6424).
func (a ProviderAdmission) WithURLRefusalsOf(previous ProviderAdmission, indices []int) ProviderAdmission {
	kept := a.WithoutURLRefusals(nil)
	for _, index := range indices {
		kept.dropHold(index)
		kept.refuseURL(index, previous.URLRefusal(index))
	}
	return kept
}

// WithURLHoldsOf keeps the node urls at these positions held, for the checks previous held them
// for, and drops this pass's refusal of them: a url held before, that a re-verification refuses only
// on what decided nothing about it (checks the deadline cut off, verdicts a retry kept;
// URLRefusalRan), keeps its state, as one a rate limit kept from answering does
// (KeepingThrottledFrom; Q156, MAG-6424).
func (a ProviderAdmission) WithURLHoldsOf(previous ProviderAdmission, indices []int) ProviderAdmission {
	kept := a.WithoutURLRefusals(indices)
	for _, index := range indices {
		kept.keepHoldOf(previous, index)
	}
	return kept
}

// HoldsURL is URLHeld, found by value in the list the pass verified, as RefusesURL is.
func (a ProviderAdmission) HoldsURL(url common.NodeUrl) bool {
	for index, verified := range a.urls {
		if reflect.DeepEqual(verified, url) {
			return a.URLHeld(index)
		}
	}
	return false
}

func (a *ProviderAdmission) throttleURL(index int, url common.NodeUrl, cause error) {
	if a.throttledURLs == nil {
		a.throttledURLs = map[int]error{}
		a.throttledURLAt = map[int]common.NodeUrl{}
	}
	a.throttledURLs[index] = cause
	a.throttledURLAt[index] = url
	if a.throttle == nil {
		a.throttle = cause
	}
}

// URLRefused reports whether the node url at this position of the list the pass
// verified (URLAt) could not be dialed or failed a check no single service owns. The router builds no endpoint
// for it and hands it no subscription.
func (a ProviderAdmission) URLRefused(index int) bool {
	_, refused := a.refusedURLs[index]
	return refused
}

// RefusesURL reports whether this node url was refused, found by value in the list
// the pass verified. A url the pass did not verify is not refused. The match is on
// the whole entry: two entries on one url that differ in their key or timeout are
// verified apart, and one's verdict says nothing about the other.
func (a ProviderAdmission) RefusesURL(url common.NodeUrl) bool {
	for index, verified := range a.urls {
		if reflect.DeepEqual(verified, url) {
			return a.URLRefused(index)
		}
	}
	return false
}

// URLAt is the node url the pass verified at this position. Positions are into that
// list, the dialed one with its generated per-path urls (MAG-4214), not into the
// configured one. ok is false for a position the pass did not verify.
func (a ProviderAdmission) URLAt(index int) (url common.NodeUrl, ok bool) {
	if index < 0 || index >= len(a.urls) {
		return common.NodeUrl{}, false
	}
	return a.urls[index], true
}

// URLRefusal is why the node url at this position was refused, nil when it was not.
func (a ProviderAdmission) URLRefusal(index int) error {
	return a.refusedURLs[index]
}

// URLRouterRefusal is one node url a pass asked, with the node's refusal of the router that one of
// its requests in the pass met (NodeRefusal), nil when none did.
type URLRouterRefusal struct {
	URL common.NodeUrl
	// Refused says the url's admission refuses it, for this refusal or any other failure.
	Refused bool
	// Throttled says the pass met only rate limits on the url: it could not tell whether the url
	// serves (URLThrottled).
	Throttled bool
	// Undecided says the pass holds the url only for checks that decided nothing about its node (a
	// 5xx, a timeout; URLHeldUndecided): it could not tell either, so the url keeps the state it had
	// (Q156, MAG-6424). A refusal of the router is never one (decidedNothing).
	Undecided bool
	Refusal   *NodeRefusal
}

// RouterRefusals lists every node url this pass asked (URLAsked), in the order it verified them,
// each with the first refusal of the router (HTTP 401, 402 or 403, gRPC 7 or 16) that its dial, its
// head read or a check it ran met. A verdict a retry kept from an earlier pass is not read again.
// The router's refusal path reads it: a refusal a boot check or a re-verification met is counted
// and alerts as a client's does (rulebook Part I R-I, MAG-6269). Only a pass's admission lists any.
func (a ProviderAdmission) RouterRefusals() []URLRouterRefusal {
	var asked []URLRouterRefusal
	for index, outcome := range a.pass {
		if !a.URLAsked(index) {
			continue
		}
		entry := URLRouterRefusal{
			URL: outcome.url, Refused: a.URLRefused(index), Throttled: a.URLThrottled(index), Undecided: a.URLHeldUndecided(index),
			Refusal: RefusalOf(outcome.err),
		}
		if entry.Refusal == nil {
			entry.Refusal = RefusalOf(outcome.headErr)
		}
		for _, check := range outcome.checks {
			if entry.Refusal != nil {
				break
			}
			if !check.kept {
				entry.Refusal = RefusalOf(check.err)
			}
		}
		asked = append(asked, entry)
	}
	return asked
}

// URLThrottled reports whether the pass met only rate limits on the node url at this
// position, so it could not tell whether the url serves.
func (a ProviderAdmission) URLThrottled(index int) bool {
	_, throttled := a.throttledURLs[index]
	return throttled
}

// URLRateLimit is the rate limit the node url at this position met, nil when it met none.
func (a ProviderAdmission) URLRateLimit(index int) error {
	return a.throttledURLs[index]
}

// URLThrottle is the rate limit a whole node url met, the first by position: nil when
// only single services were rate-limited, or nothing was.
func (a ProviderAdmission) URLThrottle() error {
	first := -1
	for index := range a.throttledURLs {
		if first < 0 || index < first {
			first = index
		}
	}
	if first < 0 {
		return nil
	}
	return a.throttledURLs[first]
}

// RefusedURLs lists the positions of the refused node urls, in order.
func (a ProviderAdmission) RefusedURLs() []int {
	indices := make([]int, 0, len(a.refusedURLs))
	for index := range a.refusedURLs {
		indices = append(indices, index)
	}
	slices.Sort(indices)
	return indices
}

// Throttled is the first rate limit this pass met in place of an answer, or nil. A
// Warning or service check the deadline cut off counts too: it decided nothing either.
func (a ProviderAdmission) Throttled() error { return a.throttle }

// Any reports whether any service or url was refused.
func (a ProviderAdmission) Any() bool { return len(a.refused) > 0 || len(a.refusedURLs) > 0 }

// Equal reports whether two admissions refuse exactly the same services and urls.
// Warnings are not compared: they switch nothing off, so they never move a session.
// The epoch path uses it to notice that a provider's admitted set has moved, which
// is the trigger for rebuilding its session — an active session reuses the
// endpoints it was built with, so a recovered service is not picked up by
// re-validating alone.
func (a ProviderAdmission) Equal(other ProviderAdmission) bool {
	if len(a.refused) != len(other.refused) || len(a.refusedURLs) != len(other.refusedURLs) {
		return false
	}
	for key := range a.refused {
		if _, ok := other.refused[key]; !ok {
			return false
		}
	}
	for index := range a.refusedURLs {
		if _, ok := other.refusedURLs[index]; !ok {
			return false
		}
	}
	// A url held out of rotation, or let back in, moves the session too: its endpoint is built
	// held (MAG-5134).
	if len(a.heldURLs) != len(other.heldURLs) {
		return false
	}
	for index := range a.heldURLs {
		if _, ok := other.heldURLs[index]; !ok {
			return false
		}
	}
	return true
}

// KeepingThrottledFrom settles what this pass could not: each url or service the
// vendor only rate-limited keeps the verdict previous gave it. A url this pass saw
// only rate-limited, or did not ask because it was held off, also keeps every
// service refusal previous gave it: none of its services was checked again. Nothing in the result
// is throttled any more, but it still names the urls this pass could only see
// rate-limited (URLThrottled): the url grace reads that, since a rate limit settles a
// url's strike no more than its verdict.
func (a ProviderAdmission) KeepingThrottledFrom(previous ProviderAdmission) ProviderAdmission {
	kept := a.refusals()
	kept.pass = a.pass
	kept.warned = maps.Clone(a.warned)
	for key := range a.unsettled {
		if _, warned := previous.warned[key]; warned {
			if kept.warned == nil {
				kept.warned = map[warningKey]struct{}{}
			}
			kept.warned[key] = struct{}{}
		}
	}
	keep := func(key admissionKey, check string) {
		if kept.refused == nil {
			kept.refused = map[admissionKey]string{}
		}
		kept.refused[key] = check
	}
	for index, cause := range a.throttledURLs {
		if previousCause, refused := previous.refusedURLs[index]; refused {
			kept.refuseURL(index, previousCause)
		}
		// None of its checks ran, so a url held out of rotation stays held, as it was held.
		if !kept.URLRefused(index) {
			kept.keepHoldOf(previous, index)
		}
		if kept.throttledURLs == nil {
			kept.throttledURLs = map[int]error{}
			kept.throttledURLAt = map[int]common.NodeUrl{}
		}
		kept.throttledURLs[index] = cause
		url := a.throttledURLAt[index]
		for key, check := range previous.refused {
			if key.url == url.Url && key.internalPath == url.InternalPath {
				keep(key, check)
			}
		}
		for key := range previous.warned {
			if key.url == url.Url && key.internalPath == url.InternalPath {
				if kept.warned == nil {
					kept.warned = map[warningKey]struct{}{}
				}
				kept.warned[key] = struct{}{}
			}
		}
	}
	for key := range a.throttledServices {
		if check, refused := previous.refused[key]; refused {
			keep(key, check)
		}
	}
	return kept
}

// WithoutURLRefusals admits the node urls at these positions again.
func (a ProviderAdmission) WithoutURLRefusals(indices []int) ProviderAdmission {
	kept := a.refusals()
	kept.throttledURLs, kept.throttledURLAt, kept.throttledServices, kept.throttle = a.throttledURLs, a.throttledURLAt, a.throttledServices, a.throttle
	kept.warned, kept.unsettled, kept.pass = a.warned, a.unsettled, a.pass
	for _, index := range indices {
		delete(kept.refusedURLs, index)
	}
	return kept
}

// refusals is a copy of the refusals alone, sharing no map with a.
func (a ProviderAdmission) refusals() ProviderAdmission {
	copied := ProviderAdmission{urls: a.urls}
	for key, check := range a.refused {
		if copied.refused == nil {
			copied.refused = map[admissionKey]string{}
		}
		copied.refused[key] = check
	}
	for index, cause := range a.refusedURLs {
		copied.refuseURL(index, cause)
	}
	for index, checks := range a.heldURLs {
		copied.holdURL(index, checks)
	}
	for index := range a.keptUndecided {
		if copied.keptUndecided == nil {
			copied.keptUndecided = map[int]struct{}{}
		}
		copied.keptUndecided[index] = struct{}{}
	}
	return copied
}

// AdmittedServices returns the services this url may still claim, and whether the
// url is worth building an endpoint for at all. A refused url is the caller's to
// drop (URLRefused); this answers for the services of one that was not.
//
// keep is false when a url that serves ONLY its add-ons (standalone-addons) has
// had every one refused. Such a url has nothing left: emptying its service list
// would flip ServesBaseCollection() to true and hand a node its operator declared
// cannot answer the base collection straight back to base traffic — the MAG-3296
// failure, re-entered from the other side.
func (a ProviderAdmission) AdmittedServices(url common.NodeUrl) (services []string, keep bool) {
	// The common case by far — every healthy provider, on every session rebuild
	// (boot, each failed-provider retry, each full pass). Returning the input
	// avoids an allocation per url per rebuild; the test pins slice identity
	// rather than equality, since a deep compare would not notice its loss.
	if len(a.refused) == 0 || len(url.Addons) == 0 {
		return url.Addons, true
	}
	services = make([]string, 0, len(url.Addons))
	for _, service := range url.Addons {
		if _, bad := a.refused[serviceKey(url, service)]; bad {
			continue
		}
		services = append(services, service)
	}
	if len(services) == 0 && !url.ServesBaseCollection() {
		return nil, false
	}
	return services, true
}

// servicesIn lists, in the url's own order, the url's services found in set.
func servicesIn[V any](set map[admissionKey]V, url common.NodeUrl) []string {
	var found []string
	for _, service := range url.Addons {
		if _, in := set[serviceKey(url, service)]; in {
			found = append(found, service)
		}
	}
	return found
}

// errKeepsNothing is the refusal of a standalone-addons url whose every declared
// service was refused: it serves no add-on, and by its config no base traffic.
var errKeepsNothing = errors.New("every service it declares was refused, and it serves no base traffic")

// servingError says why a provider has nothing left to serve from, or nil. nodeUrls
// are the provider's urls as their endpoints serve them (ServedAs). A path it
// declares a non-websocket url for has failed when every url there was refused,
// and is unknown when the rest were only rate-limited. A path that declares a url
// serving the base collection needs one of those left: a standalone-addons url
// carries no base traffic.
//
// A failed path costs that path, not the provider (MAG-4214): while another path
// is served, the provider stays and is simply not a candidate for the failed
// path's apis. So the error is a failure only when no path is served; an unknown
// path makes it the rate limit, which re-verification reads as inconclusive.
func (a ProviderAdmission) servingError(nodeUrls []common.NodeUrl) error {
	type pathState struct {
		served, base, servedBase bool
		refused, throttle        []error
	}
	paths := map[string]*pathState{}
	var order []string
	for index, url := range nodeUrls {
		if IsWebSocketURL(url.Url) {
			continue
		}
		state, seen := paths[url.InternalPath]
		if !seen {
			state = &pathState{}
			paths[url.InternalPath] = state
			order = append(order, url.InternalPath)
		}
		base := url.ServesBaseCollection()
		state.base = state.base || base
		if cause, refused := a.refusedURLs[index]; refused {
			state.refused = append(state.refused, cause)
		} else if _, keep := a.AdmittedServices(url); !keep {
			state.refused = append(state.refused, errKeepsNothing)
		} else if cause, throttled := a.throttledURLs[index]; throttled {
			state.throttle = append(state.throttle, cause)
		} else {
			state.served = true
			state.servedBase = state.servedBase || base
		}
	}
	if len(order) == 0 {
		return errors.New("no node url left serving the root path: every configured url is a websocket")
	}
	where := func(path string) string {
		if path == "" {
			return "the root path"
		}
		return "internal path " + path
	}
	var failed, unknown error
	var lost []string
	anyServed := false
	for _, path := range order {
		state := paths[path]
		served := state.served
		if state.base {
			served = state.servedBase
		}
		switch {
		case served:
			anyServed = true
		case len(state.throttle) == 0:
			lost = append(lost, path)
			if failed == nil {
				failed = fmt.Errorf("no node url left serving %s: %w", where(path), firstFailure(state.refused))
			}
		case unknown == nil:
			unknown = fmt.Errorf("no node url verified serving %s: %w", where(path), state.throttle[0])
		}
	}
	if !anyServed && failed != nil {
		return failed
	}
	for _, path := range lost {
		utils.FormatWarning("no node url left serving "+where(path)+"; keeping the provider for its other paths", nil,
			utils.LogAttr("internalPath", path))
	}
	return unknown
}

// firstFailure is the first of a path's url refusals that a check failed, not the
// deadline cut off, so a provider refused on several urls is refused under what failed;
// the first refusal when the deadline cut off every one.
func firstFailure(refusals []error) error {
	for _, cause := range refusals {
		if FailedCheck(cause) != CheckNotRun {
			return cause
		}
	}
	return refusals[0]
}

// Validate reports the first failure on any node url that costs anything (Fail or
// PartialFail), or nil.
func (cf *ChainFetcher) Validate(ctx context.Context) error {
	for _, outcome := range cf.verifyNodeUrls(ctx, verifyOptions{}) {
		if outcome.err != nil {
			return outcome.err
		}
		for _, check := range outcome.checks {
			if check.err != nil && EffectiveSeverity(check.verification) != spectypes.ParseValue_Warning {
				return chargedTo(check.verification.Name, utils.FormatError("invalid Verification on provider startup", check.err,
					utils.Attribute{Key: "Addons", Value: outcome.url.Addons}, utils.Attribute{Key: "verification", Value: check.verification.Name}))
			}
		}
	}
	return nil
}

// ValidateCollections runs the same verifications Validate does, on every node
// url, and charges each failure that costs anything to what its severity names
// (EffectiveSeverity): a PartialFail to its one service (MAG-3326), a Fail to the
// url. The provider is refused only when a path it serves has no url left — see
// servingError.
//
// Deliberately NOT derived: a base-collection failure does not turn a url into a
// standalone-addons one. Only an operator can tell "serves only EVM by design"
// from "its Substrate side is down right now".
func (cf *ChainFetcher) ValidateCollections(ctx context.Context) (ProviderAdmission, error) {
	return admissionFrom(cf.verifyNodeUrls(ctx, verifyOptions{}))
}

// ErrNotAskedHeldOff stands in for the checks of a node url a pass left out because the
// url is held off after a rate limit. It is a rate limit, so the pass reads the url as
// only rate-limited: it decides nothing, and re-verification keeps the url's last verdict
// (KeepingThrottledFrom) without sending it a request (MAG-4733).
var ErrNotAskedHeldOff = fmt.Errorf("not asked: held off after a rate limit: %w", common.StatusCodeError429)

// ValidateCollectionsExcept is ValidateCollections that does not ask the node urls at the
// positions in skip. Each reads as rate-limited with ErrNotAskedHeldOff, and a connection
// whose every url is skipped is not dialed.
func (cf *ChainFetcher) ValidateCollectionsExcept(ctx context.Context, skip map[int]struct{}) (ProviderAdmission, error) {
	return admissionFrom(cf.verifyNodeUrls(ctx, verifyOptions{skip: skip}))
}

// ValidateCollectionsAgain re-runs only the checks in only, at each node url that failed
// them in previous (at every url that has them, when previous holds one passing
// everywhere), keeps every other verdict from previous, and admits from the result as
// ValidateCollections does (MAG-3950). A url with none of them to re-run is not dialed. A url
// previous could not dial or list has no verdicts to keep, so it is verified whole, and
// so is every url when previous is no pass of this provider's urls or only names the
// whole pass. A retry of a dial (CheckConnect) names no check of any url, so it dials
// only the urls previous could not dial. The node urls at the positions in skip are not
// asked, as in ValidateCollectionsExcept.
func (cf *ChainFetcher) ValidateCollectionsAgain(ctx context.Context, previous ProviderAdmission, only []CheckID, skip map[int]struct{}) (ProviderAdmission, error) {
	if len(previous.pass) != len(cf.endpoint.NodeUrls) || len(only) == 0 || slices.ContainsFunc(only, CheckID.WholePass) {
		return cf.ValidateCollectionsExcept(ctx, skip)
	}
	set := make(map[CheckID]struct{}, len(only))
	for _, id := range only {
		set[id] = struct{}{}
	}
	failing := map[CheckID]struct{}{}
	for _, outcome := range previous.pass {
		for _, check := range outcome.checks {
			if _, due := set[checkIDOf(check.verification)]; due && check.err != nil {
				failing[checkIDOf(check.verification)] = struct{}{}
			}
		}
	}
	return admissionFrom(cf.verifyNodeUrls(ctx, verifyOptions{only: set, previous: previous.pass, failing: failing, skip: skip}))
}

// VerificationResult is the outcome of running a single spec verification against one node URL.
// It carries the spec-derived identity of the verification (Name/Addon/Extension/Severity) plus
// whether the crafted relay succeeded. It is used by the `smartrouter health` command, which
// needs every verification's result as data rather than short-circuiting on the first failure
// (as Validate does).
type VerificationResult struct {
	Name      string `json:"name"`
	Addon     string `json:"addon"`
	Extension string `json:"extension"`
	// Severity is the spec's: the router refuses on a failed "Fail" and only logs
	// a failed "Warning".
	Severity string `json:"severity"`
	Ok       bool   `json:"ok"`
	Error    string `json:"error,omitempty"`
	// CheckedOn names the provider's url whose verdict this url took, when its methods list
	// leaves out the method the check needs (MAG-5861). Empty when the url was asked itself.
	CheckedOn string `json:"checked_on,omitempty"`
}

// NodeURLValidation is one node url's health outcome, verified over its own
// connection, and what the router does with that url as a result.
type NodeURLValidation struct {
	URL string
	// LatestBlock is this url's own height: 0 when the spec gives it no height
	// request at its own path, NOT_APPLICABLE when the request failed
	// (LatestBlockError says why).
	LatestBlock      int64
	LatestBlockError string
	// Error is set when the url could not be dialed or its verifications listed.
	Error         string
	Verifications []VerificationResult
	// Refused: the router builds nothing for this url, for the reason Refusal
	// gives. Throttled: its checks were only rate-limited, which decides nothing.
	// RefusedServices / ThrottledServices: the same, for one service of a url the
	// router otherwise admits; a service check the deadline cut off is throttled too.
	// UnknownServices are the refused ones the spec does not define at all.
	// Held names the checks that could not run for want of a method definition, and
	// Undecided the checks that decided nothing about the node (Q156: a 5xx, a timeout, a
	// body that is not the protocol's shape, MAG-5861, MAG-6424): either holds the url,
	// admitted but out of rotation (ProviderAdmission.URLHeld).
	Refused           bool
	Refusal           string
	Throttled         string
	Held              string
	Undecided         string
	RefusedServices   []string
	ThrottledServices []string
	UnknownServices   []string
}

// ValidateReport verifies every node url over its own connection, reads each url's
// own height, and returns every result with the router's verdict on the provider:
// nil when the router would admit it. It is the engine behind `smartrouter health`.
func (cf *ChainFetcher) ValidateReport(ctx context.Context) ([]NodeURLValidation, error) {
	outcomes := cf.verifyNodeUrls(ctx, verifyOptions{readEveryHead: true})
	admission, err := admissionFrom(outcomes)
	results := make([]NodeURLValidation, 0, len(outcomes))
	for index, outcome := range outcomes {
		results = append(results, outcome.report(index, admission))
	}
	return results, err
}

// errCheckNotRun marks a check its pass never started: the deadline had passed. It
// carries its own check, so the failure is not published under the name of a check
// that never ran.
var errCheckNotRun error = &VerificationFailure{Check: CheckNotRun, Err: errors.New("not run: verification deadline exceeded before this check started")}

// verifyOptions is how much one verification pass asks of a provider.
type verifyOptions struct {
	// readEveryHead reads every url's height, not just the ones a check needs.
	readEveryHead bool
	// only, when set, is the checks this pass re-runs; previous is the pass whose
	// verdicts it keeps for the rest, per node url by position.
	only     map[CheckID]struct{}
	previous []nodeUrlOutcome
	// failing is the checks of only that previous holds failing, or undecided, at some
	// url. A url that passed one of them keeps that verdict: the retry is for the urls
	// that did not (MAG-4505 finding 16). A check of only that previous holds passing at
	// every url was made due by a pass that previous is not, one a rate limit left
	// unrecorded, so it runs at every url.
	failing map[CheckID]struct{}
	// skip are the positions of urls not to ask (ValidateCollectionsExcept).
	skip map[int]struct{}
}

// reruns reports whether a retry runs a check again rather than keep the verdict the pass it retries
// gave the url (known: it gave one). A due check runs again where this url failed it. A url that
// passed it keeps that verdict when another url failed it in the kept pass, since the retry is for
// that url (MAG-4505 finding 16); when no url did, the kept pass is older than what made it due, and
// it runs here too. A check with no verdict to keep runs too, whether the url's checks changed since
// the kept pass or its verdict there was inconclusive.
func (o verifyOptions) reruns(verification VerificationContainer, verdict error, known bool) bool {
	_, due := o.only[checkIDOf(verification)]
	_, failedElsewhere := o.failing[checkIDOf(verification)]
	return !known || inconclusive(verdict) || (due && (verdict != nil || !failedElsewhere))
}

// kept is the outcome previous gave the url at index, when this pass keeps verdicts
// from it: nil when it re-runs everything, or previous could not dial or list that url.
func (o verifyOptions) kept(index int) *nodeUrlOutcome {
	if o.only == nil || index >= len(o.previous) || o.previous[index].err != nil {
		return nil
	}
	return &o.previous[index]
}

type checkOutcome struct {
	verification VerificationContainer
	err          error
	// kept is a verdict a retry kept from an earlier pass instead of running the check, or one
	// taken from another url of the provider (checkedAt).
	kept bool
	// checkedAt names the provider's url whose verdict this is, when the url's methods list
	// leaves out the method the check needs and that url runs the check (MAG-5861).
	checkedAt string
	// ranAtSibling is a verdict taken from another url (checkedAt) that ran the check in this
	// pass, not one it kept from an earlier pass. A failure of it was found this pass for this url
	// too, as it would have been had the url been asked: it counts toward the url's grace
	// (URLRefusalRan), though the failed run is the other url's (Rerun).
	ranAtSibling bool
	// undecided is a failure that decided nothing about the node (Q156): of a check asked
	// although the url's methods list leaves out the method it needs (settleUnlisted, MAG-5861),
	// or of any other check (settleInconclusive, MAG-6424). It costs what a check that could not
	// run costs (holdsUndecided).
	undecided bool
	// askedAfter is the verdict of a check the url left to another url of its provider and was asked
	// itself once every url was verified, since that url gave no verdict it could take (askItself).
	// A retry resolves it afresh, as every check the url leaves to another url (ownChecks).
	askedAfter bool
}

// keptFromEarlier reports whether a check's verdict comes from an earlier pass, kept by a retry
// instead of running the check again: what refused the url then was counted then. A verdict
// taken from another url that ran the check in this pass is not (ranAtSibling).
func keptFromEarlier(check checkOutcome) bool {
	return check.kept && !check.ranAtSibling
}

// holdsUndecided reports whether a check's failure decided nothing, and so costs what its failure
// would cost no more than a hold: a check no provider of the chain has a method definition for
// (noMethodDefinition, MAG-5134), or a check that decided nothing (MAG-5861, MAG-6424). A
// basic check, or an add-on check the spec made mandatory, holds the url out of rotation; any other
// add-on check refuses only its add-on on the url, as not run. Neither is a strike.
func holdsUndecided(check checkOutcome) bool {
	return check.undecided || noMethodDefinition(check.err)
}

// inconclusive reports whether a verdict decided nothing about the node: a rate limit,
// or a check the deadline cut off. A retry never keeps one; it runs the check again.
func inconclusive(err error) bool {
	return err != nil && (IsRateLimitFailure(err) || FailedCheck(err) == CheckNotRun)
}

// nodeUrlOutcome is one node url's pass: its connection, its head, every check.
type nodeUrlOutcome struct {
	url common.NodeUrl
	// provider is the name of the url's provider, which the log lines name the url by
	// (logName), with its fingerprint.
	provider string
	// served is url as its relay endpoint serves it (ServedAs).
	served common.NodeUrl
	// err is set when the url could not be dialed or its checks could not be listed.
	err     error
	head    int64
	headErr error
	checks  []checkOutcome
	// unknown are the names in the url's addons the spec does not define. The url is
	// verified without them, and admission refuses each as a service.
	unknown []string
	// borrowed are the checks the url left to another url of its provider (leaveToSiblings).
	// resolveBorrowed adds their verdicts to checks once the pass is over.
	borrowed []borrowedCheck
	// askItself are the borrowed checks whose verdict the url could not take (resolveBorrowed): the
	// url is asked them once every url is verified (connectionGroup.askItself).
	askItself []borrowedCheck
	// verified is the url as its checks are asked (urlChecks).
	verified common.NodeUrl
	// unlisted are the url's checks outside its methods list, by verdictKey, with the method the list
	// leaves out: asked anyway (leaveToSiblings), taken from another url (resolveBorrowed), or asked
	// after all (askItself). settleIdentity and settleUnlisted read their verdicts once the pass is
	// over.
	unlisted map[string]string
}

func (o nodeUrlOutcome) report(index int, admission ProviderAdmission) NodeURLValidation {
	result := NodeURLValidation{
		URL:           o.url.UrlStr(),
		LatestBlock:   o.head,
		Verifications: make([]VerificationResult, 0, len(o.checks)),
	}
	if o.err != nil {
		result.Error = reportText(o.err)
	}
	if o.headErr != nil {
		result.LatestBlockError = reportText(o.headErr)
	}
	for _, check := range o.checks {
		verification := VerificationResult{
			Name:      check.verification.Name,
			Addon:     check.verification.Addon,
			Extension: check.verification.Extension,
			Severity:  EffectiveSeverity(check.verification).String(),
			Ok:        check.err == nil,
			CheckedOn: check.checkedAt,
		}
		if check.err != nil {
			verification.Error = reportText(check.err)
		}
		result.Verifications = append(result.Verifications, verification)
	}
	// Named whatever else the url's verdict is: a url refused for another check
	// still carries the typo, and health should say both at once.
	result.UnknownServices = o.unknown
	if cause, refused := admission.refusedURLs[index]; refused {
		result.Refused, result.Refusal = true, reportText(cause)
		return result
	}
	if _, keep := admission.AdmittedServices(o.served); !keep {
		result.Refused, result.Refusal = true, errKeepsNothing.Error()
		return result
	}
	if cause, throttled := admission.throttledURLs[index]; throttled {
		result.Throttled = reportText(cause)
	}
	if checks, held := admission.heldURLs[index]; held {
		var awaiting, undecided []string
		for _, name := range checks {
			if slices.ContainsFunc(o.checks, func(check checkOutcome) bool { return check.undecided && check.verification.Name == name }) {
				undecided = append(undecided, name)
			} else {
				awaiting = append(awaiting, name)
			}
		}
		result.Held, result.Undecided = strings.Join(awaiting, ", "), strings.Join(undecided, ", ")
	}
	result.RefusedServices = servicesIn(admission.refused, o.url)
	result.ThrottledServices = servicesIn(admission.throttledServices, o.url)
	return result
}

// reportText is an error's text as a health row carries it: redacted, as a log line is
// (utils.RedactSecrets). `smartrouter health` prints the report.
func reportText(err error) string {
	return utils.RedactSecrets(err.Error())
}

// admissionFrom charges every failed check that costs anything to what its severity
// names (EffectiveSeverity) — one service on one url for a PartialFail, the url for a
// Fail — setting a rate limit apart from a refusal, and refuses the provider only
// when a path it serves is left with no url (servingError).
func admissionFrom(outcomes []nodeUrlOutcome) (ProviderAdmission, error) {
	return admit(outcomes, true)
}

// admit is admissionFrom, logging what it refuses only with logRefusals: Rerun admits a
// pass's verdicts a second time, and its refusals were logged the first.
func admit(outcomes []nodeUrlOutcome, logRefusals bool) (ProviderAdmission, error) {
	var admission ProviderAdmission
	for index, outcome := range outcomes {
		var failed, throttled, cutOff error
		// held are the checks no provider of the chain has a method definition for (MAG-5134).
		var held []string
		charge := func(err error) {
			switch {
			case IsRateLimitFailure(err):
				if throttled == nil {
					throttled = err
				}
			case FailedCheck(err) == CheckNotRun:
				// Charged only when nothing that ran failed: a url is refused under the
				// check that failed, not under one the deadline never reached.
				if cutOff == nil {
					cutOff = err
				}
			case failed == nil:
				failed = err
			}
		}
		if outcome.err != nil {
			charge(outcome.err)
		}
		for _, name := range outcome.unknown {
			admission.fail(outcome.url, name, CheckUnsupportedAddon)
			if !logRefusals {
				continue
			}
			utils.FormatWarning("ignoring a node url add-on this spec does not define; the url serves the rest", nil,
				utils.LogAttr("endpoint", outcome.logName()),
				utils.LogAttr("addon", name),
				utils.LogAttr("hint", "fix the name in the url's addons, or remove it"),
			)
		}
		for _, check := range outcome.checks {
			if check.err == nil {
				continue
			}
			severity := EffectiveSeverity(check.verification)
			service := refusedServiceFor(check.verification)
			if holdsUndecided(check) {
				// Inconclusive: it decided nothing (MAG-5134, MAG-5861, MAG-6424), and costs what its
				// failure would cost, no more. A check whose failure costs the url, a basic one or an add-on
				// check the spec made mandatory, holds the url out of rotation: asked only as a route's last
				// url, and never cached. One whose failure costs only its add-on costs only that: admission
				// holds whole urls, not one service of a url, so that add-on's service is refused on this
				// url as a failed check refuses it, and the url's other traffic stays in rotation. Neither
				// is a strike, and a re-verification keeps the url and the service as they were
				// (WithoutURLHolds, WithUndecidedServicesOf). A retry runs the check again (Retries), and the chain's retry loop runs one no
				// definition let run as soon as the chain gains a definition (AwaitsDefinition). A Warning
				// check switches nothing off, failed or not.
				switch {
				case severity == spectypes.ParseValue_Warning:
				case service == "" || severity == spectypes.ParseValue_Fail:
					held = append(held, check.verification.Name)
				default:
					// Refused as not run: it is no failed run of the check (R&D rule 7). One that decided
					// nothing is logged by the router as it records the pass, which decides what it costs:
					// boot refuses the service, and a re-verification keeps it as it was (UndecidedChecks).
					admission.fail(outcome.url, service, CheckNotRun)
					if !logRefusals || check.undecided {
						break
					}
					utils.FormatWarning("refusing one service for this url until its check can run: no provider of the chain has given a definition of the method it calls", outcome.nodeError(check.err),
						utils.LogAttr("endpoint", outcome.logName()),
						utils.LogAttr("service", service),
						utils.LogAttr("verification", check.verification.Name),
					)
				}
				continue
			}
			if severity == spectypes.ParseValue_Warning {
				// Switches nothing off; published so it is seen (MAG-3950). A rate
				// limit or the deadline decided nothing, so it is not a failure.
				if IsRateLimitFailure(check.err) || FailedCheck(check.err) == CheckNotRun {
					admission.unsettle(outcome.url, service, check.verification.Name, check.err)
				} else {
					admission.warn(outcome.url, service, check.verification.Name)
				}
				continue
			}
			switch {
			case service == "" || severity == spectypes.ParseValue_Fail:
				// A basic check, or an add-on check the spec made mandatory: the url goes.
				charge(chargedTo(check.verification.Name, fmt.Errorf("%s verification failed: %w", check.verification.Name, check.err)))
			case inconclusive(check.err):
				// A rate limit, or the deadline cut the check off: it decided nothing, and
				// the service keeps what the last pass knew (KeepingThrottledFrom).
				admission.throttleService(outcome.url, service, check.err)
			default:
				admission.fail(outcome.url, service, FailedCheck(chargedTo(check.verification.Name, check.err)))
				if !logRefusals {
					continue
				}
				utils.FormatWarning("refusing one service for this url, keeping the provider", outcome.nodeError(check.err),
					utils.LogAttr("endpoint", outcome.logName()),
					utils.LogAttr("service", service),
					utils.LogAttr("addon", check.verification.Addon),
					utils.LogAttr("extension", check.verification.Extension),
					utils.LogAttr("verification", check.verification.Name),
				)
			}
		}
		// A refused url is said to fail its checks here, not to be refused: whether the
		// refusal takes effect is the router's to decide. It keeps a url that served under
		// a grace for its first failed pass, and writes "refusing node url" once the
		// refusal does take effect (MAG-5731).
		switch {
		case failed != nil:
			admission.refuseURL(index, failed)
			if logRefusals {
				utils.FormatWarning("node url failed its checks", outcome.nodeError(failed), utils.LogAttr("endpoint", outcome.logName()))
			}
		case throttled != nil:
			admission.throttleURL(index, outcome.url, throttled)
			if logRefusals && !errors.Is(throttled, ErrNotAskedHeldOff) {
				utils.FormatWarning("node url rate-limited its checks; not refusing it", outcome.nodeError(throttled), utils.LogAttr("endpoint", outcome.logName()))
			}
		case cutOff != nil:
			// Refused, since nothing proves the url serves, but no strike against one
			// that does (URLRefusalRan).
			admission.refuseURL(index, cutOff)
			if logRefusals {
				utils.FormatWarning("node url's checks did not finish before the deadline", outcome.nodeError(cutOff), utils.LogAttr("endpoint", outcome.logName()))
			}
		}
		if len(held) > 0 && !admission.URLRefused(index) {
			admission.holdURL(index, held)
		}
	}
	served := make([]common.NodeUrl, len(outcomes))
	admission.urls = make([]common.NodeUrl, len(outcomes))
	for index, outcome := range outcomes {
		served[index] = outcome.served
		admission.urls[index] = outcome.url
	}
	admission.pass = outcomes
	if err := admission.servingError(served); err != nil {
		return admission, &refusedPass{admission: admission, err: err}
	}
	return admission, nil
}

// verifyNodeUrls runs each node url's verifications over its own connection. Urls
// that share a connection — alike in all but the services they declare — are dialed
// once and asked each check once, in order; urls that do not are asked
// concurrently, so one that hangs costs only itself. Outcomes are in configured
// order.
//
// A url whose methods list leaves out a check's method takes another url's verdict for it once
// every url is verified (resolveBorrowed, MAG-5861), and is asked the ones it could not take in a
// second round over the same connections (askItself). The checks of the node's chain and every
// other check outside a url's list are then read (settleIdentity, settleUnlisted), and every check
// within it that decided nothing (settleInconclusive, MAG-6424).
func (cf *ChainFetcher) verifyNodeUrls(ctx context.Context, opts verifyOptions) []nodeUrlOutcome {
	outcomes := make([]nodeUrlOutcome, len(cf.endpoint.NodeUrls))
	cover := cf.methodCoverOf()
	positions := connectionGroups(cf.endpoint.NodeUrls)
	groups := make([]*connectionGroup, len(positions))
	for i, members := range positions {
		groups[i] = cf.newConnectionGroup(cf.endpoint.NodeUrls[members[0]])
	}
	inEachGroup := func(ask func(group *connectionGroup, index int)) {
		var wg sync.WaitGroup
		for i, members := range positions {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for _, index := range members {
					ask(groups[i], index)
				}
			}()
		}
		wg.Wait()
	}
	inEachGroup(func(group *connectionGroup, index int) {
		if _, skipped := opts.skip[index]; skipped {
			outcomes[index] = group.notAsked(cf.endpoint.NodeUrls[index])
			return
		}
		outcomes[index] = group.verify(ctx, index, cf.endpoint.NodeUrls[index], opts, opts.kept(index), cover)
	})
	settleIdentity(outcomes)
	resolveBorrowed(outcomes, opts)
	inEachGroup(func(group *connectionGroup, index int) { group.askItself(ctx, &outcomes[index]) })
	for index := range outcomes {
		settleUnlisted(outcomes[index].checks, outcomes[index].unlisted, outcomes[index].logName())
		settleInconclusive(outcomes[index].checks, outcomes[index].unlisted)
	}
	return outcomes
}

// connectionGroups splits node urls by the connection they need — everything but
// the services a url declares — keeping configured order within each group.
func connectionGroups(urls []common.NodeUrl) [][]int {
	var order []string
	groups := map[string][]int{}
	for index, url := range urls {
		key := connectionKey(url)
		if _, seen := groups[key]; !seen {
			order = append(order, key)
		}
		groups[key] = append(groups[key], index)
	}
	out := make([][]int, 0, len(order))
	for _, key := range order {
		out = append(out, groups[key])
	}
	return out
}

func connectionKey(url common.NodeUrl) string {
	url.Addons, url.SkipVerifications, url.Methods, url.StandaloneAddons = nil, nil, nil, false
	key, err := json.Marshal(url)
	if err != nil {
		// Unreachable for NodeUrl's field types; a url alone is still a correct, coarser key.
		return url.Url + "\x00" + url.InternalPath
	}
	return string(key)
}

// connectionGroup is one connection's share of a pass: the node urls that share
// it, dialed once, with each check asked once and each head read once.
type connectionGroup struct {
	cf      *ChainFetcher
	parser  ChainParser
	url     common.NodeUrl
	router  ChainRouter
	dialErr error
	dialed  bool
	heads   map[string]headRead
	checks  map[string]error
}

type headRead struct {
	block int64
	err   error
}

func (cf *ChainFetcher) newConnectionGroup(url common.NodeUrl) *connectionGroup {
	parser := cf.chainParser
	if cf.nodeUrlRouter != nil {
		// A gRPC proxy binds its parser to the connection it dials, so a group that
		// dials its own connection gets a parser of its own.
		parser = CloneChainParserForValidation(cf.chainParser)
	}
	return &connectionGroup{cf: cf, parser: parser, url: url, heads: map[string]headRead{}, checks: map[string]error{}}
}

func (g *connectionGroup) dial(ctx context.Context) (ChainRouter, error) {
	if !g.dialed {
		g.dialed = true
		if g.cf.nodeUrlRouter == nil {
			g.router = g.cf.chainRouter
		} else {
			g.router, g.dialErr = g.cf.nodeUrlRouter(ctx, g.url, g.parser)
		}
	}
	return g.router, g.dialErr
}

// notAsked is the share of a pass of a url the pass leaves out: rate-limited, with nothing
// sent (ErrNotAskedHeldOff).
func (g *connectionGroup) notAsked(url common.NodeUrl) nodeUrlOutcome {
	outcome := nodeUrlOutcome{url: url, served: url, provider: g.cf.providerName(), err: ErrNotAskedHeldOff, head: spectypes.NOT_APPLICABLE}
	if served, err := ServedAs(g.parser, url); err == nil {
		outcome.served = served
	}
	return outcome
}

// verify is one url's share of a pass. A websocket url answers only for the checks
// the router widens to the websocket extension, and for none when websocket
// verification is off — it is then only dialed.
//
// With kept, the url's outcome in the pass a retry keeps verdicts from, it re-runs only
// the checks in opts.only that it failed, and keeps the verdicts of the rest. A url with
// none of them to re-run is not dialed: its outcome is kept whole.
//
// A check outside the url's methods list that another url of the provider runs itself is not asked
// here (leaveToSiblings): the pass gives the url that url's verdict once every url is verified
// (resolveBorrowed, MAG-5861).
func (g *connectionGroup) verify(ctx context.Context, index int, url common.NodeUrl, opts verifyOptions, kept *nodeUrlOutcome, cover methodCover) (outcome nodeUrlOutcome) {
	outcome.url, outcome.served, outcome.provider = url, url, g.cf.providerName()
	utils.FormatDebug("starting validation for url", utils.LogAttr("endpoint", outcome.logName()))
	served, url, unknown, verifications, socket, err := g.cf.urlChecks(g.parser, url)
	outcome.served, outcome.unknown = served, unknown
	if err != nil {
		outcome.err = err
		return outcome
	}
	if !socket && len(verifications) == 0 {
		utils.FormatWarning("no verifications for url", nil, utils.LogAttr("endpoint", outcome.logName()))
	}
	var unlisted map[string]string
	verifications, outcome.borrowed, unlisted = g.leaveToSiblings(index, url, verifications, cover, outcome.logName())

	outcome.verified, outcome.unlisted = url, unlisted

	// The checks this pass runs (opts.reruns), and the verdicts it keeps for the others.
	var keptVerdicts map[string]error
	toRun := verifications
	if kept != nil {
		keptVerdicts = make(map[string]error, len(kept.checks))
		for _, check := range ownChecks(kept.checks) {
			keptVerdicts[verdictKey(check.verification)] = check.err
		}
		toRun = nil
		for _, verification := range verifications {
			verdict, known := keptVerdicts[verdictKey(verification)]
			if opts.reruns(verification, verdict, known) && !skipVerification(url, verification.Name) {
				toRun = append(toRun, verification)
			}
		}
		if len(toRun) == 0 {
			whole := *kept
			own := ownChecks(kept.checks)
			whole.checks = make([]checkOutcome, len(own))
			for i, check := range own {
				check.kept = true
				whole.checks[i] = check
			}
			whole.borrowed, whole.askItself = outcome.borrowed, nil
			whole.verified, whole.unlisted = url, unlisted
			return whole
		}
	}
	rerun := make(map[string]struct{}, len(toRun))
	for _, verification := range toRun {
		rerun[verdictKey(verification)] = struct{}{}
	}

	router, err := g.dial(ctx)
	if err != nil {
		// A dial the deadline cut off reads as a cut-off, as a check it cut off does, and
		// the url's height was never read.
		outcome.err = chargedTo(CheckConnect, deadlineContext(ctx, fmt.Errorf("connect: %w", err)))
		outcome.head = spectypes.NOT_APPLICABLE
		return outcome
	}

	needHead := needsLatestBlock(url, toRun)
	switch {
	case ctx.Err() != nil:
		// The deadline passed before this url's turn, on a connection another url kept
		// busy: nothing is asked, and every check below is not run.
		outcome.head = spectypes.NOT_APPLICABLE
	case needHead || (opts.readEveryHead && readsOwnHead(g.parser, url, socket) && !headLeftOut(g.parser, url)):
		outcome.head, outcome.headErr = g.head(ctx, router, url)
	case kept != nil:
		outcome.head, outcome.headErr = kept.head, kept.headErr
	}
	// Only a check that needs the head is handed one, so every mode verifies alike.
	var latestBlock uint64
	if needHead && outcome.headErr == nil {
		latestBlock = uint64(outcome.head)
	}

	for _, verification := range verifications {
		if skipVerification(url, verification.Name) {
			utils.FormatDebug("Skipping Verification due to provider configuration (skip-verifications setting)", utils.LogAttr("verification", verification.Name))
			continue
		}
		if _, runs := rerun[verdictKey(verification)]; !runs {
			outcome.checks = append(outcome.checks, checkOutcome{verification: verification, err: keptVerdicts[verdictKey(verification)], kept: true})
			continue
		}
		var verifyErr error
		switch {
		case verificationNeedsHead(verification) && outcome.headErr != nil:
			// Before the deadline: a head read that ran and hung is the url's failure,
			// not a check the deadline cut off, which is no strike.
			verifyErr = &VerificationFailure{Check: CheckLatestBlock, Err: fmt.Errorf("latest block unavailable: %w", outcome.headErr)}
		case ctx.Err() != nil:
			verifyErr = errCheckNotRun
		default:
			verifyErr = g.check(ctx, router, verification, latestBlock)
		}
		// No provider of the chain has given a definition of the method this check calls, so the
		// check cannot run. It is inconclusive and no strike, and admit decides what it costs: a basic
		// or mandatory check holds the url out of rotation (served only as a route's last url, its
		// replies never cached), and any other add-on check refuses only its add-on on the url
		// (MAG-5134). A retry runs it again (Retries), by when another provider may have given a
		// definition.
		if noMethodDefinition(verifyErr) {
			utils.FormatWarning("verification inconclusive: no provider of the chain has given a definition of the method it calls", outcome.nodeError(verifyErr),
				utils.LogAttr("verification", verification.Name),
				utils.LogAttr("endpoint", outcome.logName()))
			outcome.checks = append(outcome.checks, checkOutcome{verification: verification, err: verifyErr})
			continue
		}
		outcome.checks = append(outcome.checks, checkOutcome{verification: verification, err: verifyErr})
		// A check outside the url's methods list that settleUnlisted reads otherwise than as a
		// failure gets its own line: settleUnlisted's, or, with one within the list that decided
		// nothing (settleInconclusive), the router's as it records the pass (UndecidedChecks).
		_, outside := unlisted[verdictKey(verification)]
		if verifyErr != nil && (outside && readUnlisted(verifyErr) == unlistedAsIs || !outside && !inconclusiveCheck(verification, verifyErr)) {
			utils.FormatWarning("failed verification on provider startup", outcome.nodeError(verifyErr), utils.LogAttr("verification", verification.Name), utils.LogAttr("endpoint", outcome.logName()))
		}
	}
	return outcome
}

func (g *connectionGroup) head(ctx context.Context, router ChainRouter, url common.NodeUrl) (int64, error) {
	key := strings.Join(url.Addons, ",") + "\x00" + strconv.FormatBool(url.ServesBaseCollection())
	if read, ok := g.heads[key]; ok {
		return read.block, read.err
	}
	block, err := g.cf.readHead(ctx, router, g.parser, url)
	g.heads[key] = headRead{block: block, err: err}
	return block, err
}

// verdictKey identifies one verification value among a url's checks, for keeping its
// verdict: everything that makes it its own request and expectation.
func verdictKey(verification VerificationContainer) string {
	parsing := verification.ParseDirective
	return strings.Join([]string{
		verification.Name, verification.Addon, verification.Extension, verification.InternalPath,
		verification.ConnectionType, parsing.ApiName, parsing.FunctionTemplate, verification.Value,
		strconv.FormatUint(verification.LatestDistance, 10),
	}, "\x00")
}

func (g *connectionGroup) check(ctx context.Context, router ChainRouter, verification VerificationContainer, latestBlock uint64) error {
	parsing := verification.ParseDirective
	// verifyVia reads the head only for a check measured from it. Every other check is the
	// same request whatever height a url read, and the head can move between two urls' reads.
	head := latestBlock
	if verification.LatestDistance == 0 {
		head = 0
	}
	key := strings.Join([]string{
		verification.Name, verification.Addon, verification.Extension, verification.InternalPath,
		verification.ConnectionType, parsing.ApiName, parsing.FunctionTemplate, verification.Value,
		strconv.FormatUint(verification.LatestDistance, 10), strconv.FormatUint(head, 10),
	}, "\x00")
	if err, asked := g.checks[key]; asked {
		return err
	}
	err := g.cf.verifyWithRetries(ctx, router, g.parser, verification, latestBlock)
	g.checks[key] = err
	return err
}

// nodeUrlVerifications is everything a url serves: the base collection and each of
// its add-ons, and each scoped to its extensions. GetVerifications returns only the
// extension-scoped checks for a url declaring an extension, and such a url still
// takes base traffic.
func (cf *ChainFetcher) nodeUrlVerifications(chainParser ChainParser, url common.NodeUrl) ([]VerificationContainer, error) {
	scoped, err := chainParser.GetVerifications(url.Addons, url.InternalPath, cf.endpoint.ApiInterface)
	if err != nil || len(url.Addons) == 0 {
		return verificationsForNodeUrl(url, scoped), err
	}
	addons, extensions, err := chainParser.SeparateAddonsExtensions(context.Background(), url.Addons)
	if err != nil {
		return nil, err
	}
	if len(extensions) == 0 {
		return verificationsForNodeUrl(url, scoped), nil
	}
	unscoped, err := chainParser.GetVerifications(addons, url.InternalPath, cf.endpoint.ApiInterface)
	if err != nil {
		return nil, err
	}
	return verificationsForNodeUrl(url, append(unscoped, scoped...)), nil
}

// ServedAs is a url as its relay endpoint serves it: standalone-addons names add-on
// collections, so a url declaring only extensions serves the base collection.
// Verification, the provider's serving check and the endpoint builder all read a
// url's base traffic from it, so they cannot disagree.
//
// A name the spec does not define does not count as an add-on (MAG-3950). On a
// standalone-addons url that defines no add-on, such a name may have been the url's
// only add-on, and the url takes no base traffic, so it is refused: it keeps nothing.
func ServedAs(chainParser ChainParser, url common.NodeUrl) (common.NodeUrl, error) {
	if !url.StandaloneAddons || len(url.Addons) == 0 {
		return url, nil
	}
	addons, extensions, err := chainParser.SeparateAddonsExtensions(context.Background(), url.Addons)
	if len(addons) == 0 {
		if err != nil {
			_, unknown := definedServices(url.Addons, addons, extensions)
			return url, &VerificationFailure{Check: CheckUnsupportedAddon, Err: fmt.Errorf(
				"standalone-addons url declares no add-on this spec defines (%s is neither an add-on nor an extension), and serves no base traffic",
				strings.Join(unknown, ", "))}
		}
		url.StandaloneAddons = false
	}
	return url, nil
}

// DefinedServices splits a url's addons into the names the spec defines, as an add-on
// or an extension, and the ones it does not, each in the url's order. A name the spec
// does not define is ignored where the url is served (MAG-3950): admission refuses it
// as a service with check unsupported-addon, and the url serves the rest.
func DefinedServices(chainParser ChainParser, declared []string) (defined, unknown []string) {
	if len(declared) == 0 {
		return declared, nil
	}
	addons, extensions, err := chainParser.SeparateAddonsExtensions(context.Background(), declared)
	if err == nil {
		return declared, nil
	}
	return definedServices(declared, addons, extensions)
}

func definedServices(declared, addons, extensions []string) (defined, unknown []string) {
	for _, name := range declared {
		switch {
		case name == "" || slices.Contains(addons, name) || slices.Contains(extensions, name):
			defined = append(defined, name)
		case !slices.Contains(unknown, name):
			unknown = append(unknown, name)
		}
	}
	return defined, unknown
}

// socketVerifications keeps the checks a websocket url answers for: those in a
// collection that subscribes, which the router widens to the websocket extension.
func socketVerifications(chainParser ChainParser, verifications []VerificationContainer) []VerificationContainer {
	if chainParser.SkipWebsocketVerification() {
		return nil
	}
	kept := make([]VerificationContainer, 0, len(verifications))
	for _, verification := range verifications {
		if slices.Contains(getExtensionsForVerification(verification, chainParser), WebSocketExtension) {
			kept = append(kept, verification)
		}
	}
	return kept
}

// readsOwnHead reports whether a report pass reads this url's height: the spec
// gives it a height request at its own path, and it is not a socket that is only
// dialed. A root url of an internal-path spec gets its height request at a path
// its relays never take.
func readsOwnHead(chainParser ChainParser, url common.NodeUrl, socket bool) bool {
	if socket && chainParser.SkipWebsocketVerification() {
		return false
	}
	_, collection, ok := chainParser.GetParsingByTagForCollection(spectypes.FUNCTION_TAG_GET_BLOCKNUM, url.Addons, url.InternalPath, url.ServesBaseCollection())
	return ok && collection != nil && collection.CollectionData.InternalPath == url.InternalPath
}

// readHead asks a url for the head of the collections it serves (MAG-3296),
// with the same retry budget a check gets.
func (cf *ChainFetcher) readHead(ctx context.Context, router ChainRouter, chainParser ChainParser, url common.NodeUrl) (int64, error) {
	var block int64
	var err error
	for attempts := 0; attempts < 3; attempts++ {
		block, err = cf.fetchLatestBlockNumVia(ctx, router, chainParser, url.Addons, url.InternalPath, url.ServesBaseCollection())
		if stopValidateRetries(err) || ctx.Err() != nil {
			break
		}
	}
	if err != nil {
		return spectypes.NOT_APPLICABLE, deadlineContext(ctx, err)
	}
	return block, nil
}

// verifyWithRetries gives a check several chances, for a node still starting up. An attempt that met a
// null round is followed by one for the epoch before (headPastNullRound).
func (cf *ChainFetcher) verifyWithRetries(ctx context.Context, router ChainRouter, chainParser ChainParser, verification VerificationContainer, latestBlock uint64) error {
	var err error
	for attempts := 0; attempts < 3; attempts++ {
		err = cf.verifyVia(ctx, router, chainParser, verification, latestBlock)
		if stopValidateRetries(err) || ctx.Err() != nil {
			break
		}
		latestBlock = headPastNullRound(err, verification, latestBlock)
	}
	return deadlineContext(ctx, err)
}

// deadlineContext says so when a failure came with the pass's deadline: the
// connector closes as the deadline passes, and its own words would hide why.
//
// The clock decides, not ctx.Err() alone. A dial or read that runs into the deadline
// fails at the deadline's own time, and ctx.Err() stays nil until the runtime has run
// the context's timer. Read in that gap, a dial the deadline cut off came back as a
// bare "dial tcp ...: i/o timeout" (MAG-4919).
func deadlineContext(ctx context.Context, err error) error {
	if err == nil || !deadlinePassed(ctx) {
		return err
	}
	return &deadlineFailure{err: err}
}

// deadlinePassed reports whether ctx has ended or its deadline is behind the clock.
func deadlinePassed(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	deadline, ok := ctx.Deadline()
	return ok && !time.Now().Before(deadline)
}

func (cf *ChainFetcher) populateCache(relayData *pairingtypes.RelayPrivateData, reply *pairingtypes.RelayReply, requestedBlockHash []byte, finalized bool) {
	if cf.cache != nil && cf.cache.CacheActive() && (requestedBlockHash != nil || finalized) {
		new_ctx := context.Background()
		new_ctx, cancel := context.WithTimeout(new_ctx, common.CacheWriteTimeout)
		defer cancel()
		// provider side doesn't use SharedStateId, so we default it to empty so it wont have effect.

		hash, _, err := HashCacheRequest(relayData, cf.endpoint.ChainID)
		if err != nil {
			utils.FormatError("populateCache Failed getting Hash for request", err)
			return
		}

		_, averageBlockTime, _, _ := cf.chainParser.ChainBlockStats()
		// BlocksHashesToHeights is left unset on purpose: the router learns no
		// block-hash→height mappings (MAG-3807). In the router this write is unreachable
		// anyway — every NewChainFetcher passes Cache: nil (health_cmd.go, spec_reverifier.go,
		// testing.go) — but it is the site a future writer would most plausibly wire up
		// first, so the omission is stated here rather than implied (MAG-3892).
		err = cf.cache.SetEntry(new_ctx, &pairingtypes.RelayCacheSet{
			RequestHash:      hash,
			BlockHash:        requestedBlockHash,
			ChainId:          cf.endpoint.ChainID,
			Response:         reply,
			Finalized:        finalized,
			OptionalMetadata: nil,
			RequestedBlock:   relayData.RequestBlock,
			SeenBlock:        relayData.SeenBlock, // seen block is latestBlock so it will hit consumers requesting it.
			SharedStateId:    "",
			AverageBlockTime: int64(averageBlockTime),
		})
		if err != nil {
			utils.FormatWarning("chain fetcher error updating cache with new entry", err)
		}
	}
}

func getExtensionsForVerification(verification VerificationContainer, chainParser ChainParser) []string {
	extensions := []string{verification.Extension}

	collectionKey := CollectionKey{
		InternalPath:   verification.InternalPath,
		Addon:          verification.Addon,
		ConnectionType: verification.ConnectionType,
	}

	if chainParser.IsTagInCollection(spectypes.FUNCTION_TAG_SUBSCRIBE, collectionKey) && !chainParser.SkipWebsocketVerification() {
		if verification.Extension == "" {
			extensions = []string{WebSocketExtension}
		} else {
			extensions = append(extensions, WebSocketExtension)
		}
	}

	return extensions
}

func (cf *ChainFetcher) verifyVia(ctx context.Context, router ChainRouter, chainParser ChainParser, verification VerificationContainer, latestBlock uint64) (err error) {
	// A node that refused the router (C6) is marked so on the check's error, whatever the check
	// made of the reply, for the refusal path (NodeRefusal, MAG-6269).
	var refusal *NodeRefusal
	defer func() { err = refusedBy(refusal, err) }()
	// So is a node that answered that the height is a null round (headPastNullRound, MAG-6400).
	nullRound := false
	defer func() { err = atNullRound(nullRound, err) }()
	parsing := &verification.ParseDirective

	collectionType := verification.ConnectionType
	path := parsing.ApiName
	data := []byte(parsing.FunctionTemplate)

	if !verification.IsActive() {
		utils.FormatDebug("skipping disabled verification", []utils.Attribute{
			{Key: "Extension", Value: verification.Extension},
			{Key: "Addon", Value: verification.Addon},
			utils.LogAttr("name", verification.Name),
			{Key: "chainID", Value: cf.endpoint.ChainID},
			{Key: "APIInterface", Value: cf.endpoint.ApiInterface},
		}...)
		return nil
	}

	// craft data for GET_BLOCK_BY_NUM verification that cannot use "earliest"
	// also check for %d because the data constructed assumes its presence
	if verification.ParseDirective.FunctionTag == spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM {
		if verification.LatestDistance != 0 && latestBlock != 0 {
			if latestBlock >= verification.LatestDistance {
				data = []byte(fmt.Sprintf(parsing.FunctionTemplate, latestBlock-verification.LatestDistance))
			} else {
				return failedFor(ReasonMismatch, utils.FormatWarning("[-] verify failed getting non-earliest block for chainMessage", fmt.Errorf("latestBlock is smaller than latestDistance"),
					utils.LogAttr("path", path),
					utils.LogAttr("latest_block", latestBlock),
					utils.LogAttr("latest_distance", verification.LatestDistance),
				))
			}
		} else if verification.Value != "" {
			expectedValue, err := strconv.ParseInt(verification.Value, 10, 64)
			if err != nil {
				return failedFor(ReasonSpec, utils.FormatError("failed converting expected value to number", err, utils.LogAttr("value", verification.Value)))
			}
			data = []byte(fmt.Sprintf(parsing.FunctionTemplate, expectedValue))
		} else {
			return failedFor(ReasonSpec, utils.FormatWarning("[-] verification misconfiguration", fmt.Errorf("FUNCTION_TAG_GET_BLOCK_BY_NUM defined without LatestDistance or LatestBlock or a proper expected value"),
				utils.LogAttr("latest_block", latestBlock),
				utils.LogAttr("latest_distance", verification.LatestDistance),
				utils.LogAttr("expected_value", verification.Value),
			))
		}
	}

	craftData := &CraftData{Path: path, Data: data, ConnectionType: collectionType, InternalPath: verification.InternalPath}
	chainMessage, err := CraftChainMessage(parsing, collectionType, chainParser, craftData, cf.ChainFetcherMetadata())
	if err != nil {
		return failedFor(ReasonSpec, utils.FormatError("[-] verify failed creating chainMessage", err, []utils.Attribute{{Key: "chainID", Value: cf.endpoint.ChainID}, {Key: "APIInterface", Value: cf.endpoint.ApiInterface}}...))
	}

	extensions := getExtensionsForVerification(verification, chainParser)

	reply, proxyUrl, chainId, err := router.SendNodeMsg(ctx, chainMessage, extensions)
	if refusal = sendRefusal(err); err == nil {
		refusal = replyRefusal(reply, chainMessage)
	}
	if err != nil {
		return failedFor(requestFailure(err), answeredWith(cf.sendVerdict(err), utils.FormatWarning("[-] verify failed sending chainMessage", metrics.NodeError(err, cf.providerName(), proxyUrl.Url),
			utils.LogAttr("chainID", cf.endpoint.ChainID),
			utils.LogAttr("APIInterface", cf.endpoint.ApiInterface),
			utils.LogAttr("extensions", extensions),
		)))
	}
	if reply == nil || reply.RelayReply == nil {
		return failedFor(ReasonRequestFailed, utils.FormatWarning("[-] verify failed sending chainMessage, reply or reply.RelayReply are nil", nil,
			utils.LogAttr("chainID", cf.endpoint.ChainID),
			utils.LogAttr("APIInterface", cf.endpoint.ApiInterface),
		))
	}
	nullRound = isNullRoundReply(reply.RelayReply.Data)

	// A reply the check cannot read is the node's error when the interface's checker says the node
	// answered with one (a JSON-RPC error object, an error status).
	unreadable := ReasonBadReply
	if nodeError, _ := chainMessage.CheckResponseError(reply.RelayReply.Data, reply.StatusCode); nodeError {
		unreadable = ReasonNodeError
	}
	// The registry's reading of the node's error reply rides on each failure below, so a check whose
	// method a url's methods list leaves out tells a node that does not know the method from one
	// that failed (MAG-5861).
	nodeFailure := func(reason string, err error) error {
		return failedFor(reason, answeredWith(cf.replyVerdict(chainMessage, reply), err))
	}
	// mismatch is a value the check read that is not the one it wants. Read from a reply whose status
	// says the node or a gateway in front of it failed (a 5xx, a 408: C5), or that what the check asked
	// for is not here (a 404, which the REST table reads as data not held: the node does not hold it,
	// or its gateway does not route the path), the value is no answer to the check but that reply's
	// own: a gRPC gateway's 503 carries {"code":14} and its 404 {"code":5}, and a check that reads an
	// error reply's code (COSMOSSDK's simulate) read it as a wrong value. The registry's reading of the
	// reply decides it instead (decidedNothing): a C5 decided nothing, nor did a 404 to a check that
	// asks for no data (Q156, MAG-6424).
	mismatch := func(err error) error {
		if reply.StatusCode >= http.StatusInternalServerError || reply.StatusCode == http.StatusRequestTimeout || reply.StatusCode == http.StatusNotFound {
			return nodeFailure(ReasonNodeError, err)
		}
		return failedFor(ReasonMismatch, err)
	}
	if nodeErr := grpcNodeErrorReply(reply, chainMessage); nodeErr != nil {
		return nodeFailure(ReasonNodeError, utils.FormatWarning("[-] verify failed: the node answered with an error", nodeErr,
			utils.LogAttr("chain_id", chainId),
			utils.LogAttr("Api_interface", cf.endpoint.ApiInterface),
			utils.LogAttr("Method", parsing.GetApiName()),
		))
	}

	parserInput, err := FormatResponseForParsing(reply.RelayReply, chainMessage)
	if err != nil {
		// Not the protocol's shape: no body, or one the interface cannot read as its message (MAG-6424).
		return nodeFailure(unreadable, &notProtocolShape{err: utils.FormatWarning("[-] verify failed to parse result", err,
			utils.LogAttr("chain_id", chainId),
			utils.LogAttr("Api_interface", cf.endpoint.ApiInterface),
			utils.LogAttr("function_template", parsing.FunctionTemplate),
		)})
	}

	// unshaped is a reply the check could not read whose body is not JSON at all, on REST: not the
	// protocol's shape, so the check learned nothing about the node (Q156, MAG-6424). The REST proxy
	// lets such a 2xx through when its body happens to read as a jq program ("ok"). A JSON body that
	// lacks what the check reads is the node's answer.
	unshaped := func(err error) error {
		if cf.endpoint.ApiInterface == spectypes.APIInterfaceRest && !json.Valid(reply.RelayReply.Data) {
			return &notProtocolShape{err: err}
		}
		return err
	}

	parsedInput := parser.ParseBlockFromReply(parserInput, parsing.ResultParsing, parsing.Parsers)
	if parsedInput.GetRawParsedData() == "" {
		return nodeFailure(unreadable, unshaped(utils.FormatWarning("[-] verify failed to parse result", nil,
			utils.LogAttr("chainId", chainId),
			utils.LogAttr("endpoint", metrics.NodeLogName(cf.providerName(), proxyUrl.Url)),
			utils.LogAttr("Method", parsing.GetApiName()),
			utils.LogAttr("Response", parser.CapStringLen(string(reply.RelayReply.Data))),
		)))
	}

	parserError := parsedInput.GetParserError()
	if parserError != "" {
		return nodeFailure(unreadable, unshaped(utils.FormatWarning("[-] parser returned an error", nil,
			utils.LogAttr("error", parser.CapStringLen(parserError)),
			utils.LogAttr("chainId", chainId),
			utils.LogAttr("endpoint", metrics.NodeLogName(cf.providerName(), proxyUrl.Url)),
			utils.LogAttr("Method", parsing.GetApiName()),
			utils.LogAttr("Response", parser.CapStringLen(string(reply.RelayReply.Data))),
		)))
	}
	if verification.LatestDistance != 0 && latestBlock != 0 && verification.ParseDirective.FunctionTag != spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM {
		parsedResultAsNumber := parsedInput.GetBlock()
		if parsedResultAsNumber == spectypes.NOT_APPLICABLE {
			return nodeFailure(unreadable, utils.FormatWarning("[-] verify failed to parse result as number", nil,
				utils.LogAttr("chainId", chainId),
				utils.LogAttr("endpoint", metrics.NodeLogName(cf.providerName(), proxyUrl.Url)),
				utils.LogAttr("Method", parsing.GetApiName()),
				utils.LogAttr("Response", parser.CapStringLen(string(reply.RelayReply.Data))),
				utils.LogAttr("rawParsedData", parser.CapStringLen(parsedInput.GetRawParsedData())),
			))
		}
		uint64ParsedResultAsNumber := uint64(parsedResultAsNumber)
		if uint64ParsedResultAsNumber > latestBlock {
			return mismatch(utils.FormatWarning("[-] verify failed parsed result is greater than latestBlock", nil,
				utils.LogAttr("chainId", chainId),
				utils.LogAttr("endpoint", metrics.NodeLogName(cf.providerName(), proxyUrl.Url)),
				utils.LogAttr("Method", parsing.GetApiName()),
				utils.LogAttr("latestBlock", latestBlock),
				utils.LogAttr("parsedResult", uint64ParsedResultAsNumber),
			))
		}
		if latestBlock-uint64ParsedResultAsNumber < verification.LatestDistance {
			return mismatch(utils.FormatWarning("[-] verify failed expected block distance is not sufficient", nil,
				utils.LogAttr("chainId", chainId),
				utils.LogAttr("endpoint", metrics.NodeLogName(cf.providerName(), proxyUrl.Url)),
				utils.LogAttr("Method", parsing.GetApiName()),
				utils.LogAttr("latestBlock", latestBlock),
				utils.LogAttr("parsedResult", uint64ParsedResultAsNumber),
				utils.LogAttr("expected", verification.LatestDistance),
			))
		}
	}
	// some verifications only want the response to be valid, and don't care about the value
	if comparesValue(verification) {
		rawData := parsedInput.GetRawParsedData()
		if rawData != verification.Value {
			return mismatch(utils.FormatWarning("[-] verify failed expected and received are different", nil,
				utils.LogAttr("chainId", chainId),
				utils.LogAttr("endpoint", metrics.NodeLogName(cf.providerName(), proxyUrl.Url)),
				utils.LogAttr("rawParsedBlock", parser.CapStringLen(rawData)),
				utils.LogAttr("verification.Value", verification.Value),
				utils.LogAttr("Method", parsing.GetApiName()),
				utils.LogAttr("Extension", verification.Extension),
				utils.LogAttr("Addon", verification.Addon),
				utils.LogAttr("Verification", verification.Name),
			))
		}
	}

	utils.FormatDebug("[+] verified successfully",
		utils.LogAttr("chainId", chainId),
		utils.LogAttr("endpoint", metrics.NodeLogName(cf.providerName(), proxyUrl.Url)),
		utils.LogAttr("verification", verification.Name),
		utils.LogAttr("block", parsedInput.GetBlock()),
		utils.LogAttr("rawData", parser.CapStringLen(parsedInput.GetRawParsedData())),
		utils.LogAttr("verificationKey", verification.VerificationKey),
		utils.LogAttr("apiInterface", cf.endpoint.ApiInterface),
		utils.LogAttr("internalPath", proxyUrl.InternalPath),
	)
	return nil
}

// providerName is the name of the provider whose node urls the fetcher verifies, or "" for an
// endpoint built without one.
func (cf *ChainFetcher) providerName() string {
	if cf.endpoint == nil {
		return ""
	}
	return cf.endpoint.Name
}

// logName names the outcome's url in a log line: its provider's name and its fingerprint
// (metrics.NodeLogName).
func (o nodeUrlOutcome) logName() string {
	return metrics.NodeLogName(o.provider, o.url.Url)
}

// nodeError is err with the outcome's url named as relay_end names an upstream (metrics.NodeError).
func (o nodeUrlOutcome) nodeError(err error) error {
	return metrics.NodeError(err, o.provider, o.url.Url)
}

func (cf *ChainFetcher) ChainFetcherMetadata() []pairingtypes.Metadata {
	ret := []pairingtypes.Metadata{
		{Name: ChainFetcherHeaderName, Value: cf.FetchEndpoint().NetworkAddress.Address},
	}
	return ret
}

func (cf *ChainFetcher) CustomMessage(ctx context.Context, path string, data []byte, connectionType string, apiName string) ([]byte, error) {
	utils.FormatTrace("Sending CustomMessage", utils.Attribute{Key: "path", Value: path}, utils.Attribute{Key: "data", Value: data}, utils.Attribute{Key: "connectionType", Value: connectionType}, utils.Attribute{Key: "apiName", Value: apiName})
	craftData := &CraftData{Path: path, Data: data, ConnectionType: connectionType}
	parsing := &spectypes.ParseDirective{
		ApiName:          apiName,
		FunctionTemplate: "",
		ResultParsing:    spectypes.BlockParser{},
		Parsers:          []spectypes.GenericParser{},
	}
	chainMessage, err := CraftChainMessage(parsing, connectionType, cf.chainParser, craftData, cf.ChainFetcherMetadata())
	if err != nil {
		return nil, err
	}
	reply, _, _, err := cf.chainRouter.SendNodeMsg(ctx, chainMessage, nil)
	utils.FormatTrace("CustomMessage", utils.Attribute{Key: "reply", Value: reply})
	if err != nil {
		return nil, err
	}
	return reply.RelayReply.Data, nil
}

// FetchLatestBlockNum probes the chain head using the base collection's
// GET_BLOCKNUM directive. Callers that know which collections the node actually
// serves should use FetchLatestBlockNumForCollection instead — see MAG-3296.
func (cf *ChainFetcher) FetchLatestBlockNum(ctx context.Context) (int64, error) {
	return cf.FetchLatestBlockNumForCollection(ctx, nil, "", true)
}

// FetchLatestBlockNumForCollection probes the chain head with the GET_BLOCKNUM
// directive of the collection this node URL actually serves.
//
// MAG-3296: this used to be the base collection's directive for every node,
// which excluded any provider whose add-on is a disjoint api surface rather than
// a superset — an EVM-only Acala node answers the `evm` collection's
// eth_blockNumber and cannot answer the base collection's Substrate
// chain_getHeader at all. On the admission path a failed head probe returns
// before a single verification runs, so such a provider was dropped without ever
// being asked the questions it could answer.
func (cf *ChainFetcher) FetchLatestBlockNumForCollection(ctx context.Context, addons []string, internalPath string, allowBaseFallback bool) (int64, error) {
	return cf.fetchLatestBlockNumVia(ctx, cf.chainRouter, cf.chainParser, addons, internalPath, allowBaseFallback)
}

func (cf *ChainFetcher) fetchLatestBlockNumVia(ctx context.Context, router ChainRouter, chainParser ChainParser, addons []string, internalPath string, allowBaseFallback bool) (_ int64, err error) {
	// A node that refused the router (C6) is marked so on the read's error (NodeRefusal, MAG-6269).
	var refusal *NodeRefusal
	defer func() { err = refusedBy(refusal, err) }()
	parsing, apiCollection, ok := chainParser.GetParsingByTagForCollection(spectypes.FUNCTION_TAG_GET_BLOCKNUM, addons, internalPath, allowBaseFallback)
	tagName := spectypes.FUNCTION_TAG_GET_BLOCKNUM.String()
	// A read the spec gives the router no way to build is the spec's failure, not the node's: it
	// decided something, as a check the spec cannot build does (ReasonSpec, decidedNothing; MAG-6424).
	if !ok {
		return spectypes.NOT_APPLICABLE, failedFor(ReasonSpec, utils.FormatError(tagName+" tag function not found", nil, []utils.Attribute{{Key: "chainID", Value: cf.endpoint.ChainID}, {Key: "APIInterface", Value: cf.endpoint.ApiInterface}}...))
	}
	collectionData := apiCollection.CollectionData
	var craftData *CraftData
	if parsing.FunctionTemplate != "" {
		path := parsing.ApiName
		data := []byte(parsing.FunctionTemplate)
		craftData = &CraftData{Path: path, Data: data, ConnectionType: collectionData.Type}
	}
	chainMessage, err := CraftChainMessage(parsing, collectionData.Type, chainParser, craftData, cf.ChainFetcherMetadata())
	if err != nil {
		return spectypes.NOT_APPLICABLE, failedFor(ReasonSpec, utils.FormatError(tagName+" failed creating chainMessage", err, []utils.Attribute{{Key: "chainID", Value: cf.endpoint.ChainID}, {Key: "APIInterface", Value: cf.endpoint.ApiInterface}}...))
	}
	reply, proxyUrl, chainId, err := router.SendNodeMsg(ctx, chainMessage, nil)
	if refusal = sendRefusal(err); err == nil {
		refusal = replyRefusal(reply, chainMessage)
	}
	if err != nil {
		return spectypes.NOT_APPLICABLE, answeredWith(cf.sendVerdict(err), utils.FormatDebugErr(tagName+" failed sending chainMessage", err, []utils.Attribute{{Key: "chainID", Value: cf.endpoint.ChainID}, {Key: "APIInterface", Value: cf.endpoint.ApiInterface}}...))
	}
	// The registry's reading of the node's error reply rides on a failed read, as on a failed check
	// (verifyVia), so a check whose head read a url's methods list leaves out tells a node that does
	// not know the method from one that failed (MAG-5861).
	nodeSaid := func(err error) error { return answeredWith(cf.replyVerdict(chainMessage, reply), err) }
	if nodeErr := grpcNodeErrorReply(reply, chainMessage); nodeErr != nil {
		return spectypes.NOT_APPLICABLE, nodeSaid(utils.FormatDebugErr(tagName+" the node answered with an error", nodeErr, []utils.Attribute{
			{Key: "chainId", Value: chainId},
			{Key: "endpoint", Value: metrics.NodeLogName(cf.providerName(), proxyUrl.Url)},
			{Key: "Method", Value: parsing.ApiName},
		}...))
	}
	parserInput, err := FormatResponseForParsing(reply.RelayReply, chainMessage)
	if err != nil {
		return spectypes.NOT_APPLICABLE, utils.FormatDebug(tagName+" Failed formatResponseForParsing", []utils.Attribute{
			{Key: "chainId", Value: chainId},
			{Key: "endpoint", Value: metrics.NodeLogName(cf.providerName(), proxyUrl.Url)},
			{Key: "Method", Value: parsing.ApiName},
			{Key: "Response", Value: parser.CapStringLen(string(reply.RelayReply.Data))},
			{Key: "error", Value: err},
		}...)
	}
	if rateLimited := RateLimitedReplyError(cf.endpoint.ChainID, chainMessage, reply.RelayReply.Data, reply.StatusCode, parserInput); rateLimited != nil {
		return spectypes.NOT_APPLICABLE, utils.FormatDebugErr(tagName+" upstream refused the request for rate", rateLimited, []utils.Attribute{
			{Key: "chainId", Value: chainId},
			{Key: "endpoint", Value: metrics.NodeLogName(cf.providerName(), proxyUrl.Url)},
			{Key: "Method", Value: parsing.ApiName},
		}...)
	}
	if notAnAnswer := NotAnAnswerReplyError(chainMessage, reply.RelayReply.Data, reply.StatusCode); notAnAnswer != nil {
		return spectypes.NOT_APPLICABLE, nodeSaid(utils.FormatDebugErr(tagName+" reply carries an error", notAnAnswer, []utils.Attribute{
			{Key: "chainId", Value: chainId},
			{Key: "endpoint", Value: metrics.NodeLogName(cf.providerName(), proxyUrl.Url)},
			{Key: "Method", Value: parsing.ApiName},
			{Key: "Response", Value: parser.CapStringLen(string(reply.RelayReply.Data))},
		}...))
	}
	parsedInput := parser.ParseBlockFromReply(parserInput, parsing.ResultParsing, parsing.Parsers)
	blockNum := parsedInput.GetBlock()
	if blockNum == spectypes.NOT_APPLICABLE {
		return spectypes.NOT_APPLICABLE, nodeSaid(utils.FormatDebug(tagName+" Failed to parse Response", []utils.Attribute{
			{Key: "chainId", Value: chainId},
			{Key: "endpoint", Value: metrics.NodeLogName(cf.providerName(), proxyUrl.Url)},
			{Key: "Method", Value: parsing.ApiName},
			{Key: "Response", Value: parser.CapStringLen(string(reply.RelayReply.Data))},
		}...))
	}
	atomic.StoreInt64(&cf.latestBlock, blockNum)
	return blockNum, nil
}

func (cf *ChainFetcher) constructRelayData(conectionType string, path string, data []byte, requestBlock int64, addon string, extensions []string, latestBlock int64) *pairingtypes.RelayPrivateData {
	relayData := &pairingtypes.RelayPrivateData{
		ConnectionType: conectionType,
		ApiUrl:         path,
		Data:           data,
		RequestBlock:   requestBlock,
		ApiInterface:   cf.endpoint.ApiInterface,
		Metadata:       nil,
		Addon:          addon,
		Extensions:     extensions,
		SeenBlock:      latestBlock,
	}
	return relayData
}

func (cf *ChainFetcher) FetchBlockHashByNum(ctx context.Context, blockNum int64) (string, error) {
	parsing, apiCollection, ok := cf.chainParser.GetParsingByTag(spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM)
	tagName := spectypes.FUNCTION_TAG_GET_BLOCK_BY_NUM.String()
	if !ok {
		return "", utils.FormatError(tagName+" tag function not found", nil, []utils.Attribute{{Key: "chainID", Value: cf.endpoint.ChainID}, {Key: "APIInterface", Value: cf.endpoint.ApiInterface}}...)
	}
	collectionData := apiCollection.CollectionData

	if parsing.FunctionTemplate == "" {
		return "", utils.FormatError(tagName+" missing function template", nil, []utils.Attribute{{Key: "chainID", Value: cf.endpoint.ChainID}, {Key: "APIInterface", Value: cf.endpoint.ApiInterface}}...)
	}

	if blockNum < 0 {
		return "", utils.FormatError(tagName+" invalid negative block number", nil,
			[]utils.Attribute{{Key: "blockNum", Value: blockNum}, {Key: "chainID", Value: cf.endpoint.ChainID}}...)
	}

	if !common.IsSolanaFamily(cf.endpoint.ChainID) {
		res, _, err := cf.fetchSingleBlockHashByNum(ctx, blockNum, parsing, collectionData, tagName)
		return res, err
	}

	fetchFn := func(fCtx context.Context, block int64) (string, []byte, error) {
		return cf.fetchSingleBlockHashByNum(fCtx, block, parsing, collectionData, tagName)
	}
	hash, fetchedBlock, err := FetchBlockHashWithSolanaRetry(ctx, blockNum, SameSlotRetryDelay, fetchFn)
	if err != nil {
		return "", utils.FormatError(tagName+" all block-not-available retries exhausted", err,
			utils.LogAttr("originalBlock", blockNum),
			utils.LogAttr("chainID", cf.endpoint.ChainID),
		)
	}
	if fetchedBlock != blockNum {
		utils.FormatWarning("Chain Tracker fetched previous slot after block-not-available",
			nil,
			utils.LogAttr("originalBlock", blockNum),
			utils.LogAttr("fetchedBlock", fetchedBlock),
			utils.LogAttr("chainID", cf.endpoint.ChainID),
		)
	}
	return hash, nil
}

// fetchSingleBlockHashByNum fetches the block hash for a single block number.
// Returns the hash, the raw response data (for error inspection), and any error.
func (cf *ChainFetcher) fetchSingleBlockHashByNum(ctx context.Context, blockNum int64, parsing *spectypes.ParseDirective, collectionData spectypes.CollectionData, tagName string) (string, []byte, error) {
	path := parsing.ApiName
	data := []byte(fmt.Sprintf(parsing.FunctionTemplate, blockNum))
	chainMessage, err := CraftChainMessage(parsing, collectionData.Type, cf.chainParser, &CraftData{Path: path, Data: data, ConnectionType: collectionData.Type}, cf.ChainFetcherMetadata())
	if err != nil {
		return "", nil, utils.FormatError(tagName+" failed CraftChainMessage on function template", err, []utils.Attribute{{Key: "chainID", Value: cf.endpoint.ChainID}, {Key: "APIInterface", Value: cf.endpoint.ApiInterface}}...)
	}
	start := time.Now()
	reply, proxyUrl, chainId, err := cf.chainRouter.SendNodeMsg(ctx, chainMessage, nil)
	if err != nil {
		timeTaken := time.Since(start)
		return "", nil, utils.FormatDebugErr(tagName+" failed sending chainMessage", err, []utils.Attribute{{Key: "sendTime", Value: timeTaken}, {Key: "chainID", Value: cf.endpoint.ChainID}, {Key: "APIInterface", Value: cf.endpoint.ApiInterface}}...)
	}

	responseData := reply.RelayReply.Data

	if nodeErr := grpcNodeErrorReply(reply, chainMessage); nodeErr != nil {
		return "", responseData, utils.FormatDebugErr(tagName+" the node answered with an error", nodeErr, []utils.Attribute{
			{Key: "chainId", Value: chainId},
			{Key: "endpoint", Value: metrics.NodeLogName(cf.providerName(), proxyUrl.Url)},
			{Key: "Method", Value: parsing.ApiName},
		}...)
	}

	parserInput, err := FormatResponseForParsing(reply.RelayReply, chainMessage)
	if err != nil {
		return "", responseData, utils.FormatDebug(tagName+" Failed formatResponseForParsing", []utils.Attribute{
			{Key: "error", Value: err},
			{Key: "chainId", Value: chainId},
			{Key: "endpoint", Value: metrics.NodeLogName(cf.providerName(), proxyUrl.Url)},
			{Key: "Method", Value: parsing.ApiName},
			{Key: "Response", Value: parser.CapStringLen(string(responseData))},
		}...)
	}

	if rateLimited := RateLimitedReplyError(cf.endpoint.ChainID, chainMessage, responseData, reply.StatusCode, parserInput); rateLimited != nil {
		return "", responseData, utils.FormatDebugErr(tagName+" upstream refused the request for rate", rateLimited, []utils.Attribute{
			{Key: "chainId", Value: chainId},
			{Key: "endpoint", Value: metrics.NodeLogName(cf.providerName(), proxyUrl.Url)},
			{Key: "Method", Value: parsing.ApiName},
		}...)
	}
	res, err := parser.ParseBlockHashFromReplyAndDecode(parserInput, parsing.ResultParsing, parsing.Parsers)
	if err != nil {
		return "", responseData, utils.FormatDebug(tagName+" Failed ParseMessageResponse", []utils.Attribute{
			{Key: "error", Value: err},
			{Key: "chainId", Value: chainId},
			{Key: "endpoint", Value: metrics.NodeLogName(cf.providerName(), proxyUrl.Url)},
			{Key: "Method", Value: parsing.ApiName},
			{Key: "Response", Value: parser.CapStringLen(string(responseData))},
		}...)
	}
	_, _, blockDistanceToFinalization, _ := cf.chainParser.ChainBlockStats()
	latestBlock := atomic.LoadInt64(&cf.latestBlock) // assuming FetchLatestBlockNum is called before this one it's always true
	if latestBlock > 0 {
		finalized := spectypes.IsFinalizedBlock(blockNum, latestBlock, int64(blockDistanceToFinalization))
		isNodeError, _ := chainMessage.CheckResponseError(reply.RelayReply.Data, reply.StatusCode)
		if !isNodeError { // skip cache populate on node errors, this is a protection but should never get here with node error as we parse the result prior.
			cf.populateCache(cf.constructRelayData(collectionData.Type, path, data, blockNum, "", nil, latestBlock), reply.RelayReply, []byte(res), finalized)
		}
	}
	return res, responseData, nil
}

type ChainFetcherOptions struct {
	ChainRouter ChainRouter
	ChainParser ChainParser
	Endpoint    *routersession.RPCProviderEndpoint
	Cache       performance.CacheBackend
	// NodeUrlRouter, when set, is what verification sends each node url's checks
	// through: a router over that url alone, so no check lands on another url.
	NodeUrlRouter NodeUrlRouterFactory
}

func NewChainFetcher(ctx context.Context, options *ChainFetcherOptions) *ChainFetcher {
	return &ChainFetcher{
		chainRouter:   options.ChainRouter,
		nodeUrlRouter: options.NodeUrlRouter,
		chainParser:   options.ChainParser,
		endpoint:      options.Endpoint,
		cache:         options.Cache,
	}
}

// RateLimitedReplyError reads a reply whose error body is the upstream refusing the request for
// rate — a 429 a gateway mirrors into the body of a 200, or into a reply on an open WebSocket
// connection, where no HTTP status reaches the transport layer and nothing types the error on
// the way up. It returns the typed rate-limit error (no Retry-After: a body carries none) so the
// ChainTracker's hold-off and every errors.Is(err, common.StatusCodeError429) consumer read it as
// they read an HTTP 429, and nil for a reply with no error or with any other error.
// "Rate-limited" here is the registry's retryable-and-rate-limited verdict: the upstream is
// healthy but busy. A non-retryable limit (NODE_LIMIT_EXCEEDED, a request shape the node refuses)
// is not a reason to hold the endpoint off (MAG-4165).
//
// Two body forms. A JSON-RPC error envelope is read through input (RateLimitedErrorBody, which also
// takes the rate-limit wording no row named, MAG-5487). An interface that answers its errors inside
// a 2xx in its own shape is read by its request message (replyStatusClassifier):
// Sui's GraphQL server answers a rate or query-cost limit as an error coded RESOURCE_EXHAUSTED in
// a 200, which carries no JSON-RPC envelope, so the head poll failed as "failed to parse
// response", recorded no hold-off and counted a poll failure every cycle (MAG-4378).
// httpStatusCode is the reply's status, 0 when none reached the caller.
//
// Both head / block-hash fetchers call it between formatting the reply and parsing a block out
// of it: this ChainFetcher (startup verification, re-verification, the health command) and the
// per-endpoint endpointstate.EndpointPoller behind every per-url ChainTracker, which sends over
// its own DirectRPCConnection and never passes through here. The poller is the one that polls
// the url a relay dials, so it is where the body form reached the tracker as an untyped "failed
// to parse" error.
func RateLimitedReplyError(chainID string, chainMessage ChainMessageForSend, data []byte, httpStatusCode int, input parser.RPCInput) error {
	if rateLimited := rateLimitedClassifiedReply(chainID, chainMessage, data, httpStatusCode); rateLimited != nil {
		return rateLimited
	}
	jsonErr := input.GetError()
	if jsonErr == nil {
		return nil
	}
	return RateLimitedErrorBody(chainID, jsonErr.Code, jsonErr.Message)
}

// replyStatusClassifier is a request message whose interface answers its errors inside a 2xx and
// can say which HTTP status the error registry should classify a reply under
// (rpcInterfaceMessages.GraphQLMessage, which maps RESOURCE_EXHAUSTED to a 429).
type replyStatusClassifier interface {
	// ReplyVerdict reads the reply once: whether it is an error, its message, the status it stands
	// for, and the registry entry the interface's own rows file it under, or nil when the shared
	// rows decide (GraphQL: a write, MAG-5121). Each reading decodes the whole reply.
	ReplyVerdict(data []byte, httpStatusCode int) (hasError bool, errorMessage string, classificationStatus int, classified *common.RouterError)
}

// rateLimitedClassifiedReply is RateLimitedReplyError's reading of an error the request message
// classifies itself. It classifies the reply the way the relay sender classifies the same reply
// (sendGraphQLRelay): the message's own error verdict and status, on the transport the collection
// maps to, so on GraphQL a poll and a relay never disagree about whether an answer is a rate limit.
// A JSON-RPC head read also takes rate-limit wording no row named (RateLimitedErrorBody, MAG-5487),
// which a relay will not once the generic wording rows go (MAG-5248).
func rateLimitedClassifiedReply(chainID string, chainMessage ChainMessageForSend, data []byte, httpStatusCode int) error {
	if chainMessage == nil {
		return nil
	}
	classifier, ok := chainMessage.GetRPCMessage().(replyStatusClassifier)
	if !ok {
		return nil
	}
	// One reading: the message's ReplyVerdict is the CheckResponseError the chain message forwards
	// to, so the verdict, its status and its own registry entry come from one decode of the reply.
	hasError, message, status, classified := classifier.ReplyVerdict(data, httpStatusCode)
	if !hasError {
		return nil
	}
	transport := common.TransportREST
	if collection := chainMessage.GetApiCollection(); collection != nil {
		transport = common.ApiInterfaceToTransport(collection.CollectionData.ApiInterface)
	}
	if classified == nil {
		classified = common.ClassifyErrorIn(nil, common.ChainScopeOf(chainID), transport, status, message)
	}
	if classified == nil || !classified.Retryable || !classified.SubCategory.IsRateLimit() {
		return nil
	}
	return common.RateLimited(fmt.Errorf("reply error classified as %d: %s", status, message), 0)
}

// NotAnAnswerReplyError reads a head poll's reply the way a client request's reply is read, for
// an interface that answers its errors inside a 2xx in its own shape (replyStatusClassifier:
// GraphQL). It returns an error for any reply the request message does not read as an answer, and
// nil for an answer and for every interface whose errors the transport already reports.
//
// Without it a head poll parses the head out of whatever the reply carries: a GraphQL 200 with an
// errors list beside a readable head was a healthy poll, and healthy polls are what bring a
// removed provider back (MAG-5124). The verdict is the message's own (MAG-5121), so a poll and a
// relay can never disagree about whether an answer is one.
//
// Both head fetchers call it after RateLimitedReplyError, which keeps a rate limit typed as the
// hold-off's 429 (MAG-4378). The node's message is redacted, as grpcNodeErrorReply's is: the
// error takes the same way out.
func NotAnAnswerReplyError(chainMessage ChainMessageForSend, data []byte, httpStatusCode int) error {
	if chainMessage == nil {
		return nil
	}
	if _, ok := chainMessage.GetRPCMessage().(replyStatusClassifier); !ok {
		return nil
	}
	hasError, message := chainMessage.CheckResponseError(data, httpStatusCode)
	if !hasError {
		return nil
	}
	return fmt.Errorf("reply is not an answer: %s", utils.RedactSecrets(parser.CapStringLen(message)))
}

// RateLimitedErrorBody is RateLimitedReplyError for a caller holding the JSON-RPC error's code
// and message rather than a parsed reply: endpointstate.EndpointPoller.CustomMessage, behind the
// SVM tracker's latest-slot poll, which reads the raw reply and never builds an RPCInput.
//
// A head or block-hash read also takes rate-limit wording that no row decided otherwise
// (common.RateLimitWording), so it keeps reading it once the generic wording rows go, which waits
// for MAG-5248 items 2 and 3 (MAG-5487): a hold-off it records by mistake costs a poll, while a rate
// refusal it misses refuses the url at verification and has the tracker fail every poll (MAG-4165).
func RateLimitedErrorBody(chainID string, code int, message string) error {
	classified := common.ClassifyErrorIn(nil, common.ChainScopeOf(chainID), common.TransportJsonRPC, code, message)
	if classified == nil || !classified.Retryable || !classified.SubCategory.IsRateLimit() {
		if !headReadWordingDecides(classified) || !common.RateLimitWording(message) {
			return nil
		}
	}
	return common.RateLimited(fmt.Errorf("json-rpc error %d: %s", code, parser.CapStringLen(message)), 0)
}

// headReadWordingDecides reports whether a head read's error is one no specific row decided: no
// verdict, an unknown one, or JSON-RPC's -32000 catch-all. A revert, a chain's own row or any other
// named verdict keeps its reading whatever its words say.
func headReadWordingDecides(classified *common.RouterError) bool {
	return classified == nil || classified == common.RouterErrorUnknown || classified == common.RouterErrorNodeServerError
}

// grpcNodeErrorReply returns the error a gRPC node answered with, or nil when reply is the method's
// own reply. GrpcChainProxy.SendNodeMsg hands a node's error back as a reply, not as an error
// (parseGrpcNodeErrorToReply): its body is a GrpcNodeErrorResponse in JSON and its StatusCode is
// the node's gRPC code, where a served reply is the method's protobuf message with StatusCode 200.
// Decoding that JSON as the method's reply can only fail, and it failed as "proto: bad wiretype",
// which hid what the node said: a node that refuses a verification's method read as a router
// that cannot parse the chain's replies (MAG-5002).
//
// The node's message is redacted here, as a logged one is: the head and block-hash reads return
// this error, and `smartrouter health` prints what they return.
func grpcNodeErrorReply(reply *RelayReplyWrapper, chainMessage ChainMessageForSend) error {
	if _, isGrpc := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.GrpcMessage); !isGrpc || reply.StatusCode == http.StatusOK {
		return nil
	}
	nodeError := GrpcNodeErrorResponse{ErrorCode: uint32(reply.StatusCode)}
	if reply.RelayReply != nil {
		// A body that does not decode still leaves the status code, which is the node's.
		_ = json.Unmarshal(reply.RelayReply.Data, &nodeError)
	}
	return fmt.Errorf("gRPC status %s: %s", codes.Code(nodeError.ErrorCode), utils.RedactSecrets(nodeError.ErrorMessage))
}

func FormatResponseForParsing(reply *pairingtypes.RelayReply, chainMessage ChainMessageForSend) (parsable parser.RPCInput, err error) {
	var parserInput parser.RPCInput
	respData := reply.Data
	if len(respData) == 0 {
		return nil, utils.FormatDebug("result (reply.Data) is empty, can't be formatted for parsing")
	}
	rpcMessage := chainMessage.GetRPCMessage()
	if customParsingMessage, ok := rpcMessage.(chainproxy.CustomParsingMessage); ok {
		parserInput, err = customParsingMessage.NewParsableRPCInput(respData)
		if err != nil {
			return nil, utils.FormatError("failed creating NewParsableRPCInput from CustomParsingMessage", err, utils.Attribute{Key: "data", Value: parser.CapStringLen(string(respData))})
		}
	} else {
		parserInput = chainproxy.DefaultParsableRPCInput(respData)
	}
	return parserInput, nil
}

// HashCacheRequest derives the cache key for a relay without an extension directive. It computes
// on a copy and never writes to relayData, so concurrent callers are safe (MAG-4242).
func HashCacheRequest(relayData *pairingtypes.RelayPrivateData, chainId string) ([]byte, func([]byte) []byte, error) {
	return hashCacheRequest(relayData, chainId, "")
}

// isDefaultContentType reports whether a metadata entry is a Content-Type whose media type is
// application/json, the type the router sends for a REST body when the client names none.
func isDefaultContentType(entry pairingtypes.Metadata) bool {
	if !strings.EqualFold(entry.Name, "content-type") {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(entry.Value)
	return err == nil && mediaType == common.JSONContentType
}

// metadataWithoutDefaultContentType returns metadata with an application/json Content-Type
// removed, or metadata itself when it carries none, so the common case allocates nothing.
func metadataWithoutDefaultContentType(metadata []pairingtypes.Metadata) []pairingtypes.Metadata {
	if !slices.ContainsFunc(metadata, isDefaultContentType) {
		return metadata
	}
	kept := make([]pairingtypes.Metadata, 0, len(metadata)-1)
	for _, entry := range metadata {
		if !isDefaultContentType(entry) {
			kept = append(kept, entry)
		}
	}
	return kept
}

// metadataForCacheKey returns the metadata hashCacheRequest puts in the key: metadata without an
// application/json Content-Type, in a fixed order. The listeners build the forwarded metadata by
// ranging over a map of the request's headers, so two identical requests can list the same headers
// in different orders, and json.Marshal keeps whatever order it is handed. Sorting by name, then
// value, makes the key a function of the headers alone. It sorts a copy: the caller's slice is what
// the transport sends next, and spec overrides rely on its order (they come last and are applied
// in order).
func metadataForCacheKey(metadata []pairingtypes.Metadata) []pairingtypes.Metadata {
	kept := metadataWithoutDefaultContentType(metadata)
	if len(kept) < 2 {
		return kept
	}
	sorted := slices.Clone(kept)
	slices.SortStableFunc(sorted, func(a, b pairingtypes.Metadata) int {
		if byName := strings.Compare(a.Name, b.Name); byName != 0 {
			return byName
		}
		return strings.Compare(a.Value, b.Value)
	})
	return sorted
}

// hashCacheRequest derives the cache key for a relay. explicitExtensionDirective carries the
// extensions the client asked for with router-extension (requestedExtensions; "" for none). When
// present it is folded into the hash so an explicitly requested extension (e.g. "archive") lands
// in its own cache lane and cannot collide with a request that was only auto-promoted to the same
// resolved Extensions. Passing "" reproduces the historical hash, keeping existing entries valid.
func hashCacheRequest(relayData *pairingtypes.RelayPrivateData, chainId, explicitExtensionDirective string) ([]byte, func([]byte) []byte, error) {
	keyData, outputFormatter := cacheKeyRequest(relayData)
	// The layout of the JSON is the caller's own, like the id: the whitespace between tokens and
	// the order of an object's members. Neither is part of the question, so neither is part of
	// the key. The request itself keeps the bytes the caller sent.
	keyData.Data = cacheformat.RequestForKey(relayData.ApiInterface, keyData.Data)
	key, err := hashCacheKeyRequest(&keyData, chainId, explicitExtensionDirective)
	return key, outputFormatter, err
}

// cacheKeyRequest returns the copy of a relay the cache key is computed over, with the id out of
// its Data and its per-request fields cleared, and the formatter that puts the id back in a reply.
func cacheKeyRequest(relayData *pairingtypes.RelayPrivateData) (pairingtypes.RelayPrivateData, func([]byte) []byte) {
	// The key is computed on a copy with the per-request fields cleared, never on the request
	// itself: the cache lookup runs on the state-machine goroutine and the cache write inside the
	// attempt's goroutine, and the mutate-and-restore this used to do on the object both hand to
	// the node raced them (MAG-4242). RelayPrivateData is a plain struct, so the copy carries every
	// field; the slices it shares with the request are replaced, never written through.
	keyData := *relayData
	// we need to remove some data from the request so the cache will hit properly.
	inputFormatter, outputFormatter := cacheformat.FormatterForRelayRequestAndResponse(relayData.ApiInterface)
	keyData.Data = inputFormatter(relayData.Data) // remove id from request.
	keyData.Salt = nil                            // remove salt
	keyData.SeenBlock = 0                         // remove seen block
	keyData.RequestId = ""                        // remove request id (unique per request)
	keyData.XTaskId = nil                         // remove task id (unique per request)
	keyData.XTxId = nil                           // remove tx id (unique per request)
	// A forwarded Content-Type says how the node reads the bytes in Data. application/json is the
	// router's own default for a REST body, so a client that names it and one that sends none make
	// the same request and share a lane: drop it from the key. Every other value stays in the key.
	// It tells the node to read the same bytes differently, and some nodes answer a misread body
	// with a 200 (an error envelope or a default result) that is cache-eligible, so a reply to one
	// reading must never be served for another. The entries left are hashed in a fixed order,
	// because the listeners hand a request's headers over in map order (metadataForCacheKey).
	keyData.Metadata = metadataForCacheKey(relayData.Metadata)
	// we remove the discrepancy of requested block from the hash, and add it on the cache side instead
	// this is due to the fact that we don't know the latest seen block at this moment, as on shared state
	// only the cache has this information. we make sure the hashing at this stage does not include the requested block.
	// It does include it on the cache key side.
	keyData.RequestBlock = 0
	return keyData, outputFormatter
}

// hashCacheKeyRequest hashes what cacheKeyRequest returned, once its Data holds the bytes the
// key is computed over, with the chain and the explicit router-extension directive.
func hashCacheKeyRequest(keyData *pairingtypes.RelayPrivateData, chainId, explicitExtensionDirective string) ([]byte, error) {
	cashHash := &pairingtypes.CacheHash{
		Request: keyData,
		ChainId: chainId,
	}
	cashHashBytes, err := json.Marshal(cashHash)
	if err != nil {
		return nil, utils.FormatError("Failed marshalling cash hash in HashCacheRequest", err)
	}

	// Fold an explicit router-extension directive into the key so explicitly-requested extensions
	// get a dedicated cache lane, separate from requests auto-promoted to the same Extensions.
	if explicitExtensionDirective != "" {
		cashHashBytes = append(cashHashBytes, []byte("\x00router-extension="+explicitExtensionDirective)...)
	}

	// return the value
	return sigs.HashMsg(cashHashBytes), nil
}

// cacheKeySpelling reads how a relay's request is spelled (cacheformat.ReadSpelling) and returns,
// when one of cacheformat.SpellingCandidates is found, the key the request would have written
// the plain way. That key is hashCacheRequest's own for the plain request, step for step. It is
// read to be counted: no lookup and no write uses it.
func cacheKeySpelling(relayData *pairingtypes.RelayPrivateData, chainId, explicitExtensionDirective string) (cacheformat.Spelling, []byte) {
	keyData, _ := cacheKeyRequest(relayData)
	found, plainData, plainURL := cacheformat.ReadSpelling(relayData.ApiInterface, keyData.Data, keyData.ApiUrl)
	if found&cacheformat.SpellingCandidates == 0 {
		return found, nil
	}
	keyData.Data, keyData.ApiUrl = plainData, plainURL
	key, err := hashCacheKeyRequest(&keyData, chainId, explicitExtensionDirective)
	if err != nil {
		return found, nil
	}
	return found, key
}
