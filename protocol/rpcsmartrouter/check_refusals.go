package rpcsmartrouter

import (
	"context"
	"sync"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// The refusals a verification pass meets (MAG-6269). A boot check or a re-verification whose
// request the node refused (HTTP 401, 402 or 403, gRPC 7 or 16; chainlib.NodeRefusal) is a refusal
// of the router like a client's: "Alert on the first refusal per provider per chain, on every path
// - a client request, a boot check, a re-verification, a poll, a probe" (rulebook Part I R-I). It is
// counted under source boot or reverify, written as an access_refused event, and opens or joins the
// provider's episode on the listener's refusal path.
//
// The boot checks run before the listener, and so its refusal path, exists: a listener's sink holds
// what they met until ServeRPCRequests attaches the path, and hands it over in order then.

// maxPendingCheckPasses bounds what a sink holds for a listener whose path never comes: a boot pass
// is one entry per provider, and only a listener that failed to start keeps retrying without one.
const maxPendingCheckPasses = 1024

// checkPass is one provider's verification pass, as the refusal path reads it.
type checkPass struct {
	source   string
	provider string
	keyOwner string
	urls     []chainlib.URLRouterRefusal
}

// checkRefusalSink is one listener's way from its verification passes to its refusal path.
type checkRefusalSink struct {
	mu      sync.Mutex
	path    *refusalPath
	pending []checkPass
}

func newCheckRefusalSink() *checkRefusalSink { return &checkRefusalSink{} }

// attach hands the sink's passes to path from now on, the ones it holds first.
func (s *checkRefusalSink) attach(path *refusalPath) {
	if s == nil || path == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.path = path
	for _, pass := range s.pending {
		path.observeChecks(pass)
	}
	s.pending = nil
}

// observePass reads one provider's verification pass for the urls it asked: the admission, or, for a
// provider the pass refused whole, the pass that refused it (chainlib.FailedPass). ctx's source says
// whose pass it is: boot, else a re-verification.
func (s *checkRefusalSink) observePass(ctx context.Context, provider *routersession.RPCStaticProviderEndpoint, admission chainlib.ProviderAdmission, err error) {
	if s == nil || provider == nil {
		return
	}
	if failed, ok := chainlib.FailedPass(err); ok {
		admission = failed
	}
	urls := admission.RouterRefusals()
	if len(urls) == 0 {
		return
	}
	source := refusalSourceReverify
	if common.ErrorSourceOf(ctx) == common.ErrorSourceBoot {
		source = refusalSourceBoot
	}
	pass := checkPass{source: source, provider: provider.Name, keyOwner: provider.EffectiveKeyOwner(), urls: urls}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.path != nil {
		s.path.observeChecks(pass)
		return
	}
	if len(s.pending) < maxPendingCheckPasses {
		s.pending = append(s.pending, pass)
	}
}

// checkRefusalSink is the sink of the listener chainKey names, nil before its boot pass.
func (rpsr *RPCSmartRouter) checkRefusalSink(chainKey string) *checkRefusalSink {
	sink, _ := rpsr.checkRefusalSinks.Load(chainKey)
	s, _ := sink.(*checkRefusalSink)
	return s
}

type checkRefusalSinkKey struct{}

// withCheckRefusalSink tags ctx: the verification passes run under it report to sink
// (revalidateProviderCollections).
func withCheckRefusalSink(ctx context.Context, sink *checkRefusalSink) context.Context {
	if sink == nil {
		return ctx
	}
	return context.WithValue(ctx, checkRefusalSinkKey{}, sink)
}

// checkRefusalSinkOf is the sink ctx was tagged with, or nil.
func checkRefusalSinkOf(ctx context.Context) *checkRefusalSink {
	if ctx == nil {
		return nil
	}
	sink, _ := ctx.Value(checkRefusalSinkKey{}).(*checkRefusalSink)
	return sink
}

// providerURL names one url of one provider.
type providerURL struct{ provider, url string }

// observeChecks reads one provider's verification pass. A url whose request the node refused is a
// refusal: held out by the check when its admission refused the url (byCheck), else, a url the pass
// kept (a refused add-on or a Warning check), handled as on any other path, its probe included.
// A url the node did not refuse settles what a check held: checkSettled. A pass that met only rate
// limits on the url, or whose checks on it decided nothing (a 5xx, a timeout: it holds the url, which
// keeps the state it had, Q156, MAG-6424), is no answer and changes nothing.
func (rp *refusalPath) observeChecks(pass checkPass) {
	if rp == nil {
		return
	}
	var paired map[providerURL]*routersession.EndpointWithDirectConnection
	for _, asked := range pass.urls {
		if asked.Refusal == nil {
			if asked.Refused || !(asked.Throttled || asked.Undecided) {
				rp.checkSettled(pass.provider, asked.URL.Url, asked.Refused)
			}
			continue
		}
		r := refusal{
			provider: pass.provider, keyOwner: pass.keyOwner, url: asked.URL.Url, byCheck: asked.Refused,
			source: pass.source, status: asked.Refusal.Status, body: asked.Refusal.Body,
		}
		if !asked.Refused {
			if paired == nil {
				paired = rp.pairedEndpoints()
			}
			if ep := paired[providerURL{pass.provider, asked.URL.Url}]; ep != nil {
				r.endpoint, r.conn = ep.Endpoint, ep.DirectConnection
			}
		}
		rp.observe(r)
	}
}

// pairedEndpoints is the listener's urls in the pairing, by provider and url.
func (rp *refusalPath) pairedEndpoints() map[providerURL]*routersession.EndpointWithDirectConnection {
	paired := map[providerURL]*routersession.EndpointWithDirectConnection{}
	if rp.endpoints == nil {
		return paired
	}
	for _, ep := range rp.endpoints() {
		if ep != nil && ep.Endpoint != nil {
			paired[providerURL{ep.ProviderAddress, ep.Endpoint.NetworkAddress}] = ep
		}
	}
	return paired
}

// checkSettled reads a url a verification pass asked that the node did not refuse, and did not only
// rate-limit (a 429 is no answer, R-I). If the pass refused the url anyway, for another reason, a
// check removed it (R-I: the episode can end with that reason). If it admitted the url, the node
// answered the router: the url's refusal is answered, and the url is back once the pairing has it
// (expire).
func (rp *refusalPath) checkSettled(provider, url string, refused bool) {
	rp.mu.Lock()
	defer rp.mu.Unlock()
	episode := rp.episodes[provider]
	if episode == nil {
		return
	}
	held := episode.urls[url]
	if held == nil || !held.byCheck {
		return
	}
	if refused {
		held.byCheck, held.removedByCheck = false, true
		return
	}
	held.answered = true
}
