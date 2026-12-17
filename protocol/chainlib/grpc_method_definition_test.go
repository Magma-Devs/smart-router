package chainlib

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/fullstorydev/grpcurl"
	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/grpcreflect"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy/dyncodec"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func chainProxyWithStore(chain *routersession.ChainDescriptors, reflectionTimeout time.Duration) *GrpcChainProxy {
	return &GrpcChainProxy{
		BaseChainProxy:   BaseChainProxy{ChainID: "TEST", NodeUrl: common.NodeUrl{GrpcConfig: common.GrpcConfig{ReflectionTimeout: reflectionTimeout}}},
		descriptorsCache: &common.SafeSyncMap[string, *desc.MethodDescriptor]{},
		chainDescriptors: chain,
	}
}

// emptySource is a node that gives no definition of anything.
func emptySource(t *testing.T) grpcurl.DescriptorSource {
	t.Helper()
	source, err := grpcurl.DescriptorSourceFromFileDescriptors()
	require.NoError(t, err)
	return source
}

// blockingSource is a node that accepts the reflection stream and never answers.
type blockingSource struct {
	grpcurl.DescriptorSource
	release chan struct{}
}

func (b blockingSource) FindSymbol(string) (desc.Descriptor, error) {
	<-b.release
	return nil, errors.New("released")
}

// failingSource is a node whose descriptor source fails every lookup with err.
type failingSource struct {
	grpcurl.DescriptorSource
	err error
}

func (f failingSource) FindSymbol(string) (desc.Descriptor, error) { return nil, f.err }

// reflectingNodeSource is the descriptor source verification reads a node through (SendNodeMsg):
// its reflection, through grpc-config. The node serves only the gRPC health service, so nothing of
// the "bank" chain; withReflection false is a node that serves no reflection either.
func reflectingNodeSource(t *testing.T, withReflection bool) grpcurl.DescriptorSource {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	healthpb.RegisterHealthServer(srv, health.NewServer())
	if withReflection {
		reflection.Register(srv)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///node",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	client := grpcreflect.NewClientAuto(ctx, conn)
	t.Cleanup(client.Reset)
	source, err := rpcInterfaceMessages.DescriptorSourceForGrpcConfig(&common.GrpcConfig{}, rpcInterfaceMessages.DescriptorSourceFromServer(client))
	require.NoError(t, err)
	return source
}

// Verification uses a node's own definition and adds nothing to the chain's store (MAG-5134): it runs
// before the url is admitted, and a definition from a node it then refuses would be read for every
// provider of the chain. Only an admitted url's connection adds its node's definitions.
func TestGrpcChainProxy_ResolveMethod_OwnDefinitionIsNotSharedBeforeAdmission(t *testing.T) {
	chain := routersession.NewChainDescriptors()
	own, err := grpcurl.DescriptorSourceFromFileDescriptors(queryServiceFile(t, "bank"))
	require.NoError(t, err)
	cp := chainProxyWithStore(chain, 0)

	methodDescriptor, source, err := cp.resolveMethod(context.Background(), own, "bank.Query/Params")
	require.NoError(t, err)
	require.Equal(t, "bank.Query.Params", methodDescriptor.GetFullyQualifiedName())
	require.Same(t, own, source, "the node's own source reads the reply")
	_, shared := chain.Method("bank.Query", "Params")
	require.False(t, shared, "verification adds nothing to the chain's store")
}

// A node that gives no definition is verified with another provider's, read through that
// definition's own files, so the reply can be formatted. The check then runs, and the node's answer
// decides it: that holds for a node whose reflection says it lacks the method, too.
func TestGrpcChainProxy_ResolveMethod_FallsBackToAnotherProvidersDefinition(t *testing.T) {
	for name, node := range map[string]func(t *testing.T) grpcurl.DescriptorSource{
		"no definition":                  emptySource,
		"no reflection served":           func(t *testing.T) grpcurl.DescriptorSource { return reflectingNodeSource(t, false) },
		"reflection without the service": func(t *testing.T) grpcurl.DescriptorSource { return reflectingNodeSource(t, true) },
	} {
		t.Run(name, func(t *testing.T) {
			chain := routersession.NewChainDescriptors()
			other, err := grpcurl.DescriptorSourceFromFileDescriptors(queryServiceFile(t, "bank"))
			require.NoError(t, err)
			service, err := other.FindSymbol("bank.Query")
			require.NoError(t, err)
			serviceDescriptor, isService := service.(*desc.ServiceDescriptor)
			require.True(t, isService)
			chain.AddService("admitted url", serviceDescriptor) // an admitted url's connection gave it

			methodDescriptor, source, err := chainProxyWithStore(chain, time.Second).resolveMethod(context.Background(), node(t), "bank.Query/Params")
			require.NoError(t, err)
			require.Equal(t, "bank.ParamsRequest", methodDescriptor.GetInputType().GetFullyQualifiedName())
			found, err := source.FindSymbol("bank.ParamsResponse")
			require.NoError(t, err, "the source reads the shared definition's messages")
			require.Equal(t, "bank.ParamsResponse", found.GetFullyQualifiedName())
		})
	}
}

// With no definition from anyone, a check is inconclusive only when the node's lookup could not run
// (MAG-5134): a node that serves no reflection, a lookup that failed, or a descriptor set without the
// method, which is the url's config and not the node's answer. A lookup the node refused for rate
// is a rate limit, which admission reads as one: it keeps what the last pass knew of the url. Verification gets ErrNoMethodDescriptor, which it reads as a check it could not run rather
// than one the node failed, and holds the url. A node whose reflection answered that it does not
// describe the method fails the check, as a node of another chain does, and is refused.
func TestGrpcChainProxy_ResolveMethod_NoneAnywhereIsInconclusiveOnlyWhenTheLookupCouldNotRun(t *testing.T) {
	bank := func(t *testing.T) grpcurl.DescriptorSource {
		source, err := grpcurl.DescriptorSourceFromFileDescriptors(queryServiceFile(t, "bank"))
		require.NoError(t, err)
		return source
	}
	for _, tc := range []struct {
		name             string
		node             func(t *testing.T) grpcurl.DescriptorSource
		descriptorSource string
		descriptorSet    string
		path             string
		inconclusive     bool
		rateLimited      bool
	}{
		{name: "no reflection served", node: func(t *testing.T) grpcurl.DescriptorSource { return reflectingNodeSource(t, false) }, path: "bank.Query/Params", inconclusive: true},
		{name: "reflection unavailable", node: func(t *testing.T) grpcurl.DescriptorSource {
			return failingSource{DescriptorSource: emptySource(t), err: status.Error(codes.Unavailable, "reflection is down")}
		}, path: "bank.Query/Params", inconclusive: true},
		{name: "resource exhausted, not for rate (an oversized reply)", node: func(t *testing.T) grpcurl.DescriptorSource {
			return failingSource{DescriptorSource: emptySource(t), err: status.Error(codes.ResourceExhausted, "grpc: received message larger than max (5000000 vs. 4194304)")}
		}, path: "bank.Query/Params", inconclusive: true},
		{name: "reflection rate limited", node: func(t *testing.T) grpcurl.DescriptorSource {
			return failingSource{DescriptorSource: emptySource(t), err: status.Error(codes.ResourceExhausted, "reflection is rate limited")}
		}, path: "bank.Query/Params", rateLimited: true},
		{name: "a gateway's 429 inside UNAVAILABLE", node: func(t *testing.T) grpcurl.DescriptorSource {
			return failingSource{DescriptorSource: emptySource(t), err: status.Error(codes.Unavailable, "unexpected HTTP status code received from server: 429 (Too Many Requests)")}
		}, path: "bank.Query/Params", rateLimited: true},
		{name: "descriptor set without the service", node: emptySource, descriptorSource: common.GrpcDescriptorSourceFile, path: "bank.Query/Params", inconclusive: true},
		{name: "descriptor set with the service, without the method", node: bank, descriptorSource: common.GrpcDescriptorSourceFile, path: "bank.Query/Missing", inconclusive: true},
		{name: "reflection without the service", node: func(t *testing.T) grpcurl.DescriptorSource { return reflectingNodeSource(t, true) }, path: "bank.Query/Params"},
		{name: "reflection with the service, without the method", node: bank, path: "bank.Query/Missing"},
		{name: "reflection: the symbol is not a service", node: bank, path: "bank.ParamsRequest/Params"},
		// hybrid with no descriptor-set-path runs as reflection alone (HybridWithoutPath): its
		// reflection is its whole descriptor source, and its answer decides, as reflection's does.
		{name: "hybrid without a path, reflection without the service", node: func(t *testing.T) grpcurl.DescriptorSource { return reflectingNodeSource(t, true) }, descriptorSource: common.GrpcDescriptorSourceHybrid, path: "bank.Query/Params"},
		{name: "hybrid without a path, reflection with the service, without the method", node: bank, descriptorSource: common.GrpcDescriptorSourceHybrid, path: "bank.Query/Missing"},
		{name: "hybrid with a descriptor set: its reflection's miss does not decide", node: func(t *testing.T) grpcurl.DescriptorSource { return reflectingNodeSource(t, true) }, descriptorSource: common.GrpcDescriptorSourceHybrid, descriptorSet: "/etc/router/bank.protoset", path: "bank.Query/Params", inconclusive: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cp := chainProxyWithStore(routersession.NewChainDescriptors(), time.Second)
			cp.NodeUrl.GrpcConfig.DescriptorSource = tc.descriptorSource
			cp.NodeUrl.GrpcConfig.DescriptorSetPath = tc.descriptorSet
			_, _, err := cp.resolveMethod(context.Background(), tc.node(t), tc.path)
			require.Error(t, err)
			if tc.rateLimited {
				// A rate limit decides nothing either way: admission keeps what the last pass knew
				// of the url, as for any rate-limited check, and does not hold it.
				require.True(t, IsRateLimitFailure(err), "read as a rate limit: %v", err)
				require.False(t, noMethodDefinition(err), "not a check that could not run")
				require.True(t, stopValidateRetries(err), "asking again in the same pass only adds load")
				return
			}
			require.False(t, IsRateLimitFailure(err), "not a rate limit: %v", err)
			if tc.inconclusive {
				require.ErrorIs(t, err, routersession.ErrNoMethodDescriptor)
				require.True(t, noMethodDefinition(err), "a check it could not run")
				require.True(t, stopValidateRetries(err), "asking again in the same pass cannot help")
				return
			}
			require.NotErrorIs(t, err, routersession.ErrNoMethodDescriptor, "the node answered: a check it failed")
			require.False(t, noMethodDefinition(err))
			require.False(t, decidedNothing(VerificationContainer{}, failedFor(ReasonRequestFailed, err)), "its word that it does not know the method decides the check (Q156)")
		})
	}
}

// A node that accepts the reflection stream and never answers held the whole verification attempt
// (30 s). The lookup is now waited on for reflection-timeout only (MAG-5134).
func TestGrpcChainProxy_ResolveMethod_LookupIsBoundedByReflectionTimeout(t *testing.T) {
	const reflectionTimeout = 200 * time.Millisecond
	release := make(chan struct{})
	defer close(release)
	cp := chainProxyWithStore(routersession.NewChainDescriptors(), reflectionTimeout)

	start := time.Now()
	_, _, err := cp.resolveMethod(context.Background(), blockingSource{DescriptorSource: emptySource(t), release: release}, "bank.Query/Params")
	took := time.Since(start)
	require.ErrorIs(t, err, routersession.ErrNoMethodDescriptor)
	require.Contains(t, err.Error(), "reflection-timeout")
	require.Less(t, took, 10*reflectionTimeout, "returned at the reflection-timeout, not at the attempt's deadline")
}

// A check that cannot run because no provider of the chain has given a definition of the method it
// calls is inconclusive (MAG-5134). The url is admitted and refused for nothing, but held out of
// rotation: it serves only as a route's last url, and its replies are never cached. It is no strike
// against the url, and a retry runs the check again. A check the node failed still refuses it.
func TestValidate_CheckWithoutMethodDefinitionHoldsTheURL(t *testing.T) {
	url := common.NodeUrl{Url: "http://127.0.0.1:1"}
	cf := newEthChainFetcherWithRouterErr(t, fmt.Errorf("verify: %w", routersession.ErrNoMethodDescriptor))
	cf.endpoint.NodeUrls = []common.NodeUrl{url}
	admission, err := cf.ValidateCollections(context.Background())
	require.NoError(t, err, "no check failed, so nothing refuses the url")
	require.False(t, admission.Any(), "nothing is refused")
	require.True(t, admission.URLHeld(0))
	require.True(t, admission.HoldsURL(url), "the url is held out of rotation")
	require.False(t, admission.URLRefusalRan(0), "an inconclusive check is no strike")
	require.NotEmpty(t, admission.Retries(), "a retry runs the checks again")

	results, err := cf.ValidateReport(context.Background())
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.False(t, results[0].Refused)
	require.NotEmpty(t, results[0].Held, "smart-router health names the checks that could not run")

	failing := newEthChainFetcherWithReply(t, `{"jsonrpc":"2.0","id":1,"result":"0x89"}`)
	failing.endpoint.NodeUrls = []common.NodeUrl{url}
	_, err = failing.ValidateReport(context.Background())
	require.Error(t, err, "a check the node failed, another chain's id, still refuses it")
}

// A url held out of rotation, or let back in, moves the provider's session, since its endpoint is
// built held (MAG-5134). A later pass that sees the url only rate-limited keeps the held state the
// last pass gave it: none of its checks ran.
func TestProviderAdmission_AHeldURLMovesTheSessionAndOutlivesARateLimit(t *testing.T) {
	var held ProviderAdmission
	held.holdURL(0, []string{"chain-id"})
	require.False(t, held.Equal(ProviderAdmission{}), "a url held now and not before")
	require.False(t, ProviderAdmission{}.Equal(held), "a url let back in")
	require.True(t, held.Equal(held.refusals()), "the copy keeps it")

	var throttled ProviderAdmission
	throttled.throttleURL(0, common.NodeUrl{Url: "http://127.0.0.1:1"}, errors.New("429"))
	require.True(t, throttled.KeepingThrottledFrom(held).URLHeld(0), "a url only rate-limited stays held")
	require.False(t, throttled.KeepingThrottledFrom(ProviderAdmission{}).URLHeld(0))
}

// A check that could not run for want of a method definition decided nothing this pass, so it is
// no strike, as URLRefusalRan already reads it: a url that serves only its add-ons, whose add-on a
// retry kept refused, does not advance the provider's demote grace because a second check of that
// add-on could not run (urlKeptNothingRan, MAG-5134).
func TestRefusalRan_ACheckThatCouldNotRunBesideAKeptRefusalIsNoStrike(t *testing.T) {
	debugOnly := common.NodeUrl{Url: "https://a", Addons: []string{"debug"}, StandaloneAddons: true}
	kept := checkOutcome{verification: addonScoped("enabled", "debug"), err: errors.New("debug_traceTransaction is not available"), kept: true}
	couldNotRun := checkOutcome{verification: addonScoped("trace", "debug"), err: fmt.Errorf("%w: the node serves no reflection", routersession.ErrNoMethodDescriptor)}

	keptOnly, err := admissionFrom([]nodeUrlOutcome{{url: debugOnly, served: debugOnly, checks: []checkOutcome{kept}}})
	require.ErrorIs(t, err, errKeepsNothing)
	require.False(t, keptOnly.RefusalRan(), "a verdict a retry kept was already counted")

	both, err := admissionFrom([]nodeUrlOutcome{{url: debugOnly, served: debugOnly, checks: []checkOutcome{kept, couldNotRun}}})
	require.ErrorIs(t, err, errKeepsNothing)
	require.False(t, both.RefusalRan(), "a check that could not run is no strike either")
}

// A check that cannot run costs what its failure would cost, no more (MAG-5134). With the base check
// passing, an archive check (an extension check, PartialFail by default) that cannot run costs only
// the url's archive service, as a failed one does: the url is not held, and base traffic stays in
// rotation. Admission holds whole urls, not a service, so the service is refused until its check
// runs; it is no strike, and the chain verifies the provider again once it gains the definition.
// A basic check, or an add-on check the spec made mandatory, that cannot run still holds the url.
func TestAdmit_AnAddOnCheckThatCannotRunCostsOnlyItsAddOn(t *testing.T) {
	archiveURL := common.NodeUrl{Url: "https://node.example", Addons: []string{"archive"}}
	chainID := checkOutcome{verification: baseCollectionOnly("chain-id")}
	noDefinition := fmt.Errorf("verify: %w", routersession.ErrNoMethodDescriptor)
	admitWith := func(archiveErr error) ProviderAdmission {
		admission, err := admissionFrom([]nodeUrlOutcome{{url: archiveURL, served: archiveURL, checks: []checkOutcome{
			chainID,
			{verification: archiveOnBaseCollection(), err: archiveErr},
		}}})
		require.NoError(t, err)
		return admission
	}
	servesArchive := func(admission ProviderAdmission) bool {
		services, keep := admission.AdmittedServices(archiveURL)
		require.True(t, keep)
		return slices.Contains(services, "archive")
	}

	passes := admitWith(nil)
	require.True(t, servesArchive(passes))
	require.False(t, passes.URLHeld(0))
	require.False(t, passes.AwaitsDefinition())

	fails := admitWith(errors.New("pruned: no state at block 0x0"))
	require.False(t, servesArchive(fails), "a failed archive check refuses the archive service")
	require.Equal(t, []RefusedService{{Service: "archive", Check: "pruning"}}, fails.Refused(), "under the check that failed")
	require.False(t, fails.URLHeld(0), "and holds nothing")
	require.False(t, fails.URLRefused(0), "base traffic stays")

	rateLimited := admitWith(fmt.Errorf("verify: %w", common.StatusCodeError429))
	require.False(t, rateLimited.URLHeld(0), "a rate limit holds nothing")
	require.False(t, rateLimited.URLRefused(0))
	require.Error(t, rateLimited.Throttled(), "and decided nothing: the service keeps what the last pass knew")

	cannotRun := admitWith(noDefinition)
	require.False(t, servesArchive(cannotRun), "an archive check that cannot run costs the archive service")
	require.False(t, cannotRun.URLHeld(0), "and only that: the url is not held")
	require.False(t, cannotRun.URLRefused(0), "base traffic stays in rotation")
	require.False(t, cannotRun.RefusalRan(), "it is no strike")
	require.Equal(t, []RefusedService{{Service: "archive", Check: CheckNotRun}}, cannotRun.Refused(),
		"refused as a check that did not run, which no failed-check counter counts (R&D rule 7)")
	require.True(t, cannotRun.AwaitsDefinition(), "the chain verifies it again once it gains the definition")
	require.NotEmpty(t, cannotRun.Retries())

	mandatory := archiveOnBaseCollection()
	mandatory.Severity = spectypes.ParseValue_Fail
	for name, verification := range map[string]VerificationContainer{"a basic check": baseCollectionOnly("chain-id"), "a mandatory add-on check": mandatory} {
		admission, err := admissionFrom([]nodeUrlOutcome{{url: archiveURL, served: archiveURL, checks: []checkOutcome{{verification: verification, err: noDefinition}}}})
		require.NoError(t, err)
		require.True(t, admission.URLHeld(0), "%s that cannot run holds the url", name)
		require.True(t, admission.AwaitsDefinition(), name)
	}
}

// A client request whose block the parser cannot read for want of a method definition is reported
// once, with its reason, however many times its block is parsed (MAG-4563).
func TestGrpcMessage_UnreadBlockIsReportedOncePerRequest(t *testing.T) {
	parser, err := NewGrpcChainParser()
	require.NoError(t, err)
	var reasons []string
	parser.SetUnreadBlockObserver(func(reason string) { reasons = append(reasons, reason) })

	registry := dyncodec.NewRegistry(dyncodec.NewSnapshotRemote(nil))
	message := rpcInterfaceMessages.GrpcMessage{
		Msg:           []byte{0x08, 0x01},
		Path:          "bank.Query/Params",
		Registry:      registry,
		Codec:         dyncodec.NewCodec(registry),
		OnUnreadBlock: parser.unreadBlockOnce(),
	}
	require.Nil(t, message.GetParams())
	require.Nil(t, message.GetParams())
	require.Equal(t, []string{dyncodec.UnreadBlockNoSnapshot}, reasons, "no snapshot held, reported once")
}
