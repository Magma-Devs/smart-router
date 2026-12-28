package rpcsmartrouter

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/desc/builder"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-6836: a gRPC replacement that cannot be opened holds its url off for what the reason speaks for.
// Its method has no definition there, or one that does not stream, so no feed of the method opens; the
// definition does not read its request, so that feed does not. A url that cannot be reached, fails the
// lookup or refuses the router's key is held off for every feed, as before.

// The two methods of unopenedHarness's feeds.
const (
	unopenedMethod = "test.Feeds/Unopened"
	openedMethod   = "test.Feeds/Opened"
)

// feedsMethod is the definition of a method of test.Feeds whose request has one field, host.
func feedsMethod(t *testing.T, host *builder.FieldType, streams bool) *desc.MethodDescriptor {
	t.Helper()
	request := builder.NewMessage("Request").AddField(builder.NewField("host", host).SetNumber(1))
	reply := builder.NewMessage("Reply").AddField(builder.NewField("host", builder.FieldTypeString()).SetNumber(1))
	service, err := builder.NewService("Feeds").
		AddMethod(builder.NewMethod("Method", builder.RpcTypeMessage(request, false), builder.RpcTypeMessage(reply, streams))).Build()
	require.NoError(t, err)
	return service.GetMethods()[0]
}

// feedsNode is a gRPC node that holds every feed's stream open, and answers reflection as reflect does.
type feedsNode struct {
	addr string
	stop func()

	mu     sync.Mutex
	opened map[string]int // streams opened, by method path
}

// startFeedsNode starts a feedsNode. A nil reflect gives the node gRPC's own reflection service, which
// does not describe test.Feeds.
func startFeedsNode(t *testing.T, reflect func(stream grpc.ServerStream) error) *feedsNode {
	t.Helper()
	node := &feedsNode{opened: map[string]int{}}
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		path, _ := grpc.MethodFromServerStream(stream)
		if strings.HasPrefix(path, "/grpc.reflection.") {
			return reflect(stream)
		}
		if err := stream.RecvMsg(&grpc_reflection_v1.ServerReflectionRequest{}); err != nil {
			return err
		}
		node.mu.Lock()
		node.opened[strings.TrimPrefix(path, "/")]++
		node.mu.Unlock()
		<-stream.Context().Done()
		return nil
	}))
	if reflect == nil {
		reflection.Register(server)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	node.addr, node.stop = listener.Addr().String(), server.Stop
	return node
}

func (n *feedsNode) streamsOpened(method string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.opened[method]
}

// unopenedHarness is three feeds, two of unopenedMethod and one of openedMethod, each live on a url out
// of rotation (out). The one url in rotation (in) has openedMethod's definition, and of unopenedMethod
// what the test gives it.
type unopenedHarness struct {
	t             *testing.T
	manager       *DirectGRPCSubscriptionManager
	in            *feedsNode
	outURL, inURL string
	clock         *movableClock
}

// unopenedFeed is a feed of unopenedHarness, by its method and its request's host.
type unopenedFeed struct{ method, host string }

var (
	// feedNotOpened is the feed whose replacement fails: a definition with a number for its host does
	// not read the request.
	feedNotOpened = unopenedFeed{method: unopenedMethod, host: "h"}
	// feedOfItsMethod is another feed of the method, whose request that definition reads.
	feedOfItsMethod   = unopenedFeed{method: unopenedMethod, host: "7"}
	feedOfOtherMethod = unopenedFeed{method: openedMethod, host: "7"}
	unopenedFeeds     = []unopenedFeed{feedNotOpened, feedOfItsMethod, feedOfOtherMethod}
)

func newUnopenedHarness(t *testing.T, reflect func(stream grpc.ServerStream) error, definition *desc.MethodDescriptor) *unopenedHarness {
	t.Helper()
	out, in := startFeedsNode(t, nil), startFeedsNode(t, reflect)
	manager, endpoints := newUnseededGRPCFailoverManager(t, []string{out.addr, in.addr}, nil)
	served := feedsMethod(t, builder.FieldTypeString(), true)
	define := func(endpoint *common.NodeUrl, method string, definition *desc.MethodDescriptor) {
		pool, err := manager.getOrCreatePool(endpoint)
		require.NoError(t, err)
		pool.descriptors.cache.Store(strings.ReplaceAll(method, "/", "."), definition)
	}
	define(endpoints[0], unopenedMethod, served)
	define(endpoints[0], openedMethod, served)
	define(endpoints[1], openedMethod, served)
	if definition != nil {
		define(endpoints[1], unopenedMethod, definition)
	}
	h := &unopenedHarness{
		t: t, manager: manager, in: in, outURL: endpoints[0].Url, inURL: endpoints[1].Url,
		clock: withReplacementClock(&manager.subscriptionEndpoints),
	}
	for _, feed := range unopenedFeeds {
		require.Equal(t, h.outURL, h.join(feed, "first"), "premise: each feed's stream is live on the first url")
	}
	ranks := map[string]int{h.outURL: inRotationRank + 2}
	manager.SetURLLendRank(func(url string) int { return ranks[url] })
	return h
}

// join subscribes a new client to feed and returns the url it is on, once no open is in flight.
func (h *unopenedHarness) join(feed unopenedFeed, uid string) string {
	h.t.Helper()
	message := newGrpcSubscriptionMessageTo(h.t, feed.method, []byte(`{"host":"`+feed.host+`"}`), spectypes.SpecCategory{HangingApi: true})
	_, _, err := h.manager.StartSubscription(context.Background(), message, "dapp", "1.1.1.1", feed.method+feed.host+uid, nil)
	require.NoError(h.t, err)
	require.Eventually(h.t, func() bool { return grpcNoOpenInFlight(h.manager) }, 10*time.Second, 5*time.Millisecond)
	return h.urlOf(feed, uid)
}

// urlOf is the url the client uid of feed is on, "" once its stream ended.
func (h *unopenedHarness) urlOf(feed unopenedFeed, uid string) string {
	return grpcEndpointOfClient(h.manager, h.manager.ClientKey("dapp", "1.1.1.1", feed.method+feed.host+uid))
}

// TestGRPCJoin_AReplacementThatCannotBeOpenedHoldsOffWhatItsReasonSpeaksFor: the feeds the url in
// rotation can serve still get their replacements there, and only their clients leave the url out of
// rotation. Held off for every feed, one method's missing definition kept each of them on it.
func TestGRPCJoin_AReplacementThatCannotBeOpenedHoldsOffWhatItsReasonSpeaksFor(t *testing.T) {
	refused := func(code codes.Code) func(grpc.ServerStream) error {
		return func(grpc.ServerStream) error { return status.Error(code, "refused") }
	}
	const thisFeed, itsMethod, everyFeed = 1, 2, 3 // how many of unopenedFeeds, in order, are held off
	for name, tt := range map[string]struct {
		reflect    func(grpc.ServerStream) error // of the url in rotation; nil is a reflection without the method
		definition *desc.MethodDescriptor        // its definition of the method; nil has the router look it up
		down       bool
		held       int
	}{
		"its definition does not read the request": {definition: feedsMethod(t, builder.FieldTypeInt32(), true), held: thisFeed},
		"its definition does not stream":           {definition: feedsMethod(t, builder.FieldTypeString(), false), held: itsMethod},
		"its reflection lacks the method":          {held: itsMethod},
		"it serves no reflection":                  {reflect: refused(codes.Unimplemented), held: itsMethod},
		"its reflection rejects the router's key":  {reflect: refused(codes.Unauthenticated), held: everyFeed},
		"its reflection bars the router's key":     {reflect: refused(codes.PermissionDenied), held: everyFeed},
		"its reflection limits the router's rate":  {reflect: refused(codes.ResourceExhausted), held: everyFeed},
		"its reflection fails":                     {reflect: refused(codes.Unavailable), held: everyFeed},
		"its reflection does not answer":           {reflect: func(stream grpc.ServerStream) error { <-stream.Context().Done(); return nil }, held: everyFeed},
		"it cannot be reached":                     {down: true, held: everyFeed},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newUnopenedHarness(t, tt.reflect, tt.definition)
			if tt.down {
				h.in.stop()
			}
			require.Equal(t, h.outURL, h.join(feedNotOpened, "joiner"))
			require.Zero(t, h.in.streamsOpened(unopenedMethod), "premise: its replacement could not be opened")

			for i, feed := range unopenedFeeds {
				paramsKey := h.manager.hashSubscriptionParams(feed.method, []byte(`{"host":"`+feed.host+`"}`))
				require.Equal(t, i < tt.held, h.manager.heldOffForReplacements(h.inURL, subscriptionFeed{method: feed.method, params: paramsKey}), "%v", feed)
			}

			// The clients already on the url out of rotation leave it for a url that can take them.
			const grace = holdoff.InitialHoldoff / 2 // it ends within the hold-off
			require.Zero(t, h.manager.EndSubscriptionsOutOfRotation(h.clock.Now(), grace))
			h.clock.advance(grace)
			require.Equal(t, len(unopenedFeeds)-tt.held, h.manager.EndSubscriptionsOutOfRotation(h.clock.Now(), grace))
			for i, feed := range unopenedFeeds {
				if i < tt.held {
					require.Equal(t, h.outURL, h.urlOf(feed, "first"), "%v stays where it is served", feed)
					continue
				}
				require.Empty(t, h.urlOf(feed, "first"), "%v", feed)
				require.Equal(t, h.inURL, h.join(feed, "again"), "%v opens on the url in rotation", feed)
			}
		})
	}
}

// TestGRPCJoin_ASiblingOfAReplacementThatCannotBeOpenedOpensThere is the other reader of the hold-off:
// whether another feed's own replacement is sent to the url.
func TestGRPCJoin_ASiblingOfAReplacementThatCannotBeOpenedOpensThere(t *testing.T) {
	h := newUnopenedHarness(t, nil, nil)
	h.join(feedNotOpened, "joiner")
	require.Equal(t, h.outURL, h.join(feedOfItsMethod, "second"), "no definition of the method: every feed of it is held off")
	require.Equal(t, h.outURL, h.join(feedOfItsMethod, "third"))
	require.Equal(t, h.outURL, h.join(feedOfOtherMethod, "second"), "served at once by its live stream")
	require.Equal(t, h.inURL, h.join(feedOfOtherMethod, "third"), "its replacement is open on the url in rotation")
	require.Zero(t, h.in.streamsOpened(unopenedMethod))
}

// TestFailedOpenFeeds is which feeds each reason a gRPC replacement cannot be opened speaks for: the one
// it was opened for, every feed of its method, or every feed.
func TestFailedOpenFeeds(t *testing.T) {
	feed := subscriptionFeed{method: "the.Service/Method", params: "the params"}
	itsMethod, everyFeed := subscriptionFeed{method: feed.method}, subscriptionFeed{}
	noDefinition := func(cause error) error {
		return fmt.Errorf("failed to get method descriptor: %w: %w", routersession.ErrNoMethodDescriptor, cause)
	}
	for name, tt := range map[string]struct {
		err  error
		want subscriptionFeed
	}{
		"JSON its definition does not read":    {fmt.Errorf("failed to create stream: %w", chainlib.ErrSubscriptionRequestNotValidJSON), feed},
		"a binary request it does not decode":  {fmt.Errorf("failed to create stream: %w", chainlib.ErrSubscriptionRequestDoesNotDecode), feed},
		"a method that does not stream":        {fmt.Errorf("%w: the.Service/Method", chainlib.ErrSubscriptionMethodNotServerStreaming), itsMethod},
		"a method the node does not describe":  {noDefinition(status.Error(codes.NotFound, "symbol not found")), itsMethod},
		"a node that serves no reflection":     {noDefinition(status.Error(codes.Unimplemented, "unknown service")), itsMethod},
		"a lookup the node refused the key of": {noDefinition(status.Error(codes.Unauthenticated, "bad key")), everyFeed},
		"a lookup that failed":                 {noDefinition(status.Error(codes.Unavailable, "connection reset")), everyFeed},
		"a lookup that ran out of time":        {fmt.Errorf("failed to get method descriptor: %w", context.DeadlineExceeded), everyFeed},
		"no connection":                        {attemptNotSent(errors.New("failed to get connection")), everyFeed},
		"a status that came from no lookup":    {fmt.Errorf("failed to create stream: %w", status.Error(codes.NotFound, "no route")), everyFeed},
	} {
		t.Run(name, func(t *testing.T) { require.Equal(t, tt.want, failedOpenFeeds(feed, tt.err)) })
	}
}
