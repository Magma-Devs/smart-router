package routersession

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/dynamic"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Who waits for a turn at the node's reflection: only a name the router can answer from nothing it
// holds and the node's list does not name. A service the list names, a name in a file the router holds,
// and a well-known type are answered without waiting, whatever else is waiting.

// writeDescriptorSet writes a descriptor set of files and returns its path.
func writeDescriptorSet(t *testing.T, files ...protoreflect.FileDescriptor) string {
	t.Helper()
	set := &descriptorpb.FileDescriptorSet{}
	for _, file := range files {
		set.File = append(set.File, protodesc.ToFileDescriptorProto(file))
	}
	raw, err := proto.Marshal(set)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "set.pb")
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	return path
}

// waitModes are "reflection", and "hybrid" with a descriptor set that does not hold the health
// service, so the node is asked for it in both.
func waitModes(t *testing.T) map[string]func(*GRPCDirectRPCConnection) {
	return map[string]func(*GRPCDirectRPCConnection){
		"reflection": func(*GRPCDirectRPCConnection) {},
		"hybrid": func(g *GRPCDirectRPCConnection) {
			g.nodeUrl.GrpcConfig.DescriptorSource = common.GrpcDescriptorSourceHybrid
			g.nodeUrl.GrpcConfig.DescriptorSetPath = writeDescriptorSet(t, timestamppb.File_google_protobuf_timestamp_proto)
		},
	}
}

// A service the node's list names is served while names it does not name wait their turn: the first
// lookup to have the node's reflection reads the list, and the service is let through as soon as the
// list names it. The resolver has read no list before the names arrive (no warm-up).
func TestDescriptorResolver_AServiceTheNodeListsIsServedWhileOtherNamesWait(t *testing.T) {
	for mode, configure := range waitModes(t) {
		t.Run(mode, func(t *testing.T) {
			const memory = 500 * time.Millisecond
			conn, _ := startStreamCountingNode(t, true, 50*time.Millisecond)
			g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
			configure(g)
			g.nodeUrl.GrpcConfig.ReflectionTimeout = memory

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				askEach(g, serviceNames("waiting", 40))
			}()
			time.Sleep(10 * time.Millisecond)

			started := time.Now()
			md, err := g.resolver.MethodDescriptor(context.Background(), "grpc.health.v1.Health", "Check")
			require.NoError(t, err)
			require.NotNil(t, md)
			require.Less(t, time.Since(started), memory, "served without waiting behind the other names")
			wg.Wait()
		})
	}
}

// A message in a file the resolver holds, and a well-known type, are answered with no node asked and
// without waiting, while another lookup has the node's reflection: through the resolver, and through
// the router's reflection snapshot.
func TestDescriptorResolver_ANameTheRouterHoldsIsAnsweredWithoutWaiting(t *testing.T) {
	for mode, configure := range waitModes(t) {
		t.Run(mode, func(t *testing.T) {
			conn, streams := startStreamCountingNode(t, true, 0)
			g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
			configure(g)
			g.nodeUrl.GrpcConfig.ReflectionTimeout = 300 * time.Millisecond
			snapshot := takeSnapshot(t, g)
			_, err := g.resolver.MethodDescriptor(context.Background(), "grpc.health.v1.Health", "Check")
			require.NoError(t, err, "the health service's file is held from here on")
			time.Sleep(100 * time.Millisecond)

			g.resolver.place <- struct{}{}
			defer func() { <-g.resolver.place }()
			asked := streams.total.Load()

			for _, name := range []string{"grpc.health.v1.HealthCheckRequest", "google.protobuf.Timestamp", "google.protobuf.Duration"} {
				started := time.Now()
				fd, err := g.resolver.lookupSymbol(context.Background(), name)
				require.NoError(t, err, name)
				require.NotNil(t, fd.Messages().ByName(protoreflect.FullName(name).Name()), name)
				require.Less(t, time.Since(started), 100*time.Millisecond, "%s: not held behind the other lookup", name)
			}
			d, err := snapshot.LookupDescriptor(context.Background(), "google.protobuf.Timestamp")
			require.NoError(t, err)
			require.Equal(t, protoreflect.FullName("google.protobuf.Timestamp"), d.FullName())
			require.Equal(t, asked, streams.total.Load(), "no node asked")
		})
	}
}

// A type the node's reflection described once is held, and asked for no more.
func TestDescriptorResolver_ATypeTheNodeDescribedIsAskedForOnce(t *testing.T) {
	node := startAnyPayloadNode(t)
	g := newGRPCConnOverServer(t, node)

	_, err := g.resolver.lookupSymbol(context.Background(), "review419.Payload")
	require.NoError(t, err)
	asked := node.reflectionStream.Load()
	require.Positive(t, asked)
	for range 5 {
		_, err := g.resolver.lookupSymbol(context.Background(), "review419.Payload")
		require.NoError(t, err)
	}
	require.Equal(t, asked, node.reflectionStream.Load(), "held after the first answer")
}

// A node that serves no reflection says so on its list read too, as the warm-up sweep reads it: the
// lookup that read it asks the node nothing more. So one lookup costs the node what the sweep's read
// does, in "reflection" mode (the list read on the lookup's session) and in "hybrid" mode (the read on
// a session of its own).
func TestDescriptorResolver_AListReadThatSaysNoReflectionEndsTheLookup(t *testing.T) {
	for mode, configure := range noReflectionModes(t) {
		t.Run(mode, func(t *testing.T) {
			conn, swept := startStreamCountingNode(t, false, 0)
			g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
			configure(g)
			<-g.startDescriptorWarmup()
			require.Positive(t, swept.total.Load())

			conn, looked := startStreamCountingNode(t, false, 0)
			g = newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
			configure(g)
			requireServesNoReflection(t, askEach(g, []string{"routertest.one.v1.Query"})[0])
			require.Equal(t, swept.total.Load(), looked.total.Load(), "the list read only")
		})
	}
}

// anyHolderSet writes a descriptor set holding the Any holder message's file.
func anyHolderSet(t *testing.T) string {
	return writeDescriptorSet(t, anypb.File_google_protobuf_any_proto, anyHolder().UnwrapMessage().ParentFile())
}

// convertEach converts, at once, one body per type name, each naming its type in the holder's Any.
func convertEach(g *GRPCDirectRPCConnection, types []string) []error {
	errs := make([]error, len(types))
	var wg sync.WaitGroup
	for i, name := range types {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			body := []byte(fmt.Sprintf(`{"detail":{"@type":"type.googleapis.com/%s","a":1}}`, name))
			errs[i] = g.parseInputMessage(ctx, body, dynamic.NewMessage(anyHolder()))
		}()
	}
	wg.Wait()
	return errs
}

// typeNames returns n distinct message names under prefix.
func typeNames(prefix string, n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("routertest.%s%d.v1.Message", prefix, i)
	}
	return names
}

// A JSON request's conversion asks the node for the types its Anys name through the connection's
// resolver, under the same rules: a node that serves no reflection is asked once, whichever names and
// however many, and the requests are tried on another provider.
func TestGRPCParseInputMessage_TypesAreAskedOfANodeThatServesNoReflectionOnce(t *testing.T) {
	for mode, configure := range map[string]func(*GRPCDirectRPCConnection){
		"reflection": func(*GRPCDirectRPCConnection) {},
		"hybrid": func(g *GRPCDirectRPCConnection) {
			g.nodeUrl.GrpcConfig.DescriptorSource = common.GrpcDescriptorSourceHybrid
			g.nodeUrl.GrpcConfig.DescriptorSetPath = anyHolderSet(t)
		},
	} {
		t.Run(mode, func(t *testing.T) {
			conn, one := startStreamCountingNode(t, false, 0)
			g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
			configure(g)
			require.ErrorIs(t, convertEach(g, []string{"routertest.alone.v1.Message"})[0], ErrTypeLookupFailed)
			oneLookup := one.total.Load()
			require.Positive(t, oneLookup)

			conn, streams := startStreamCountingNode(t, false, 0)
			g = newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
			configure(g)
			for _, err := range convertEach(g, typeNames("atonce", 20)) {
				require.ErrorIs(t, err, ErrTypeLookupFailed, "the node's gap, tried on another provider")
				require.Contains(t, err.Error(), "(Unimplemented)")
			}
			for _, name := range typeNames("after", 10) {
				require.ErrorIs(t, convertEach(g, []string{name})[0], ErrTypeLookupFailed)
			}
			require.Equal(t, oneLookup, streams.total.Load(), "30 conversions cost the node what one lookup does")
		})
	}
}

// A conversion's types are asked one at a time of a node whose reflection does not answer in time.
func TestGRPCParseInputMessage_TypesAreAskedOfASlowNodeOneAtATime(t *testing.T) {
	conn, streams := startStreamCountingNode(t, true, 5*time.Second)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	g.nodeUrl.GrpcConfig.ReflectionTimeout = 300 * time.Millisecond

	for _, err := range convertEach(g, typeNames("slow", 20)) {
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrGRPCRequestNotValidJSON, "not the caller's mistake")
	}
	require.Equal(t, int32(1), streams.maxOpen.Load(), "one reflection stream open at a time")
}

// At most undescribedLimit lookups wait for the node's reflection or hold it. Past that, a lookup that
// is to ask the node is not made, at once, without waiting, and nothing is held against the name.
// What the resolver answers without the node never counts: a service the descriptor set holds, a type
// in a held file, a well-known type, and a service the node's list names are still answered. Names in
// flight are keyed within the key limit.
func TestDescriptorResolver_LookupsWaitingForTheNodeAreBounded(t *testing.T) {
	const memory = time.Second
	conn, _ := startStreamCountingNode(t, true, 0)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	g.nodeUrl.GrpcConfig.DescriptorSource = common.GrpcDescriptorSourceHybrid
	g.nodeUrl.GrpcConfig.DescriptorSetPath = healthDescriptorSet(t)
	g.nodeUrl.GrpcConfig.ReflectionTimeout = memory
	resolver := g.resolver
	holder, err := desc.WrapFile(anyHolder().UnwrapMessage().ParentFile())
	require.NoError(t, err)
	resolver.hold(holder)
	resolver.noteServiceList([]string{"grpc.reflection.v1.ServerReflection"})

	// Another lookup has the node's reflection, so every name below waits its turn.
	resolver.place <- struct{}{}
	t.Cleanup(func() { time.Sleep(memory + 100*time.Millisecond); <-resolver.place })

	pastKeyLimit := "routertest.v1." + strings.Repeat("a", undescribedNameLimit)
	resolver.resolveService(pastKeyLimit)
	for i := range undescribedLimit - 1 {
		resolver.resolveService(fmt.Sprintf("routertest.inflight%d.v1.Query", i))
	}
	require.Eventually(t, func() bool { return resolver.queued.Load() == undescribedLimit }, memory/2, time.Millisecond)
	resolver.resolveMu.Lock()
	for key := range resolver.inflight {
		require.LessOrEqual(t, len(key), undescribedNameLimit)
	}
	resolver.resolveMu.Unlock()

	started := time.Now()
	_, err = resolver.MethodDescriptor(context.Background(), "routertest.past.v1.Query", "Get")
	require.ErrorIs(t, err, errLookupNotMade)
	require.ErrorIs(t, err, ErrNoMethodDescriptor)
	_, err = resolver.lookupSymbol(context.Background(), "routertest.past.v1.Message")
	require.ErrorIs(t, err, errLookupNotMade)
	require.NoError(t, resolver.recentFailure("routertest.past.v1.Query"), "nothing held against the name")

	_, err = resolver.MethodDescriptor(context.Background(), "grpc.health.v1.Health", "Check")
	require.NoError(t, err, "the descriptor set's service")
	for _, name := range []string{"routertest.anyholder.v1.Holder", "google.protobuf.Timestamp"} {
		_, err = resolver.lookupSymbol(context.Background(), name)
		require.NoError(t, err, "%s: held, or a well-known type", name)
	}
	_, err = resolver.MethodDescriptor(context.Background(), "grpc.reflection.v1.ServerReflection", "ServerReflectionInfo")
	require.NoError(t, err, "a service the node's list names")
	require.Less(t, time.Since(started), memory/2, "none of these waited")
}

// A lookup waits at most one reflection-timeout for its turn: one that does not get it by then is not
// made, and the node is not asked.
func TestDescriptorResolver_ALookupWaitsAtMostOneReflectionTimeoutForItsTurn(t *testing.T) {
	const memory = 300 * time.Millisecond
	conn, streams := startStreamCountingNode(t, true, 0)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	g.nodeUrl.GrpcConfig.ReflectionTimeout = memory
	g.resolver.place <- struct{}{}
	defer func() { <-g.resolver.place }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := time.Now()
	_, err := g.resolver.MethodDescriptor(ctx, "routertest.waiting.v1.Query", "Get")
	waited := time.Since(started)
	require.ErrorIs(t, err, errLookupNotMade)
	require.GreaterOrEqual(t, waited, memory, "it waited for its turn")
	require.Less(t, waited, 2*time.Second, "for one reflection-timeout")
	require.Zero(t, streams.total.Load(), "the node was not asked")
}

// A service waiting its turn is let through as soon as a read of the node's list names it, while
// another lookup still has the node's reflection.
func TestDescriptorResolver_AListReadLetsAWaitingServiceThrough(t *testing.T) {
	const memory = time.Second
	g := newGRPCConnOverServer(t, startSlowReflectionServer(t, 0))
	g.nodeUrl.GrpcConfig.ReflectionTimeout = memory
	g.resolver.place <- struct{}{}
	defer func() { <-g.resolver.place }()

	started := time.Now()
	answered := make(chan error, 1)
	go func() {
		_, err := g.resolver.MethodDescriptor(context.Background(), "grpc.health.v1.Health", "Check")
		answered <- err
	}()
	time.Sleep(50 * time.Millisecond)
	// The list, as the warm-up sweep's read records it.
	g.resolver.noteServiceList([]string{"grpc.health.v1.Health"})

	require.NoError(t, <-answered)
	require.Less(t, time.Since(started), memory/2, "let through by the list read, not after the wait")
}

// A read of the node's list that names a service after its lookup found the service unlisted, and before
// the lookup begins to wait for its turn, lets it through too, as a read during the wait does: the wait
// does not run until the next read, or for one reflection-timeout, while another lookup has the node.
func TestDescriptorResolver_AListReadJustBeforeTheWaitLetsAServiceThrough(t *testing.T) {
	const memory = time.Second
	g := newGRPCConnOverServer(t, startSlowReflectionServer(t, 0))
	g.nodeUrl.GrpcConfig.ReflectionTimeout = memory
	g.resolver.place <- struct{}{}
	defer func() { <-g.resolver.place }()

	// The read lands between askNode's check of the list and takePlace.
	g.resolver.noteServiceList([]string{"grpc.health.v1.Health"})
	started := time.Now()
	release, err := g.resolver.takePlace("grpc.health.v1.Health")
	require.NoError(t, err)
	release()
	require.Less(t, time.Since(started), memory/2, "let through by the list read, not after the wait")
}

// In "hybrid" mode the first lookup to have the node's reflection reads the node's list first, on a
// session and a reflection-timeout of its own (readListToVouch). When the node answers it, the lookup
// still has a whole reflection-timeout after it: a node that answers each reflection stream within the
// reflection-timeout, but not two in a row, is found on the first lookup.
func TestDescriptorResolver_TheListReadToVouchLeavesTheLookupItsWholeReflectionTimeout(t *testing.T) {
	conn, streams := startStreamCountingNode(t, true, 600*time.Millisecond)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	g.nodeUrl.GrpcConfig.DescriptorSource = common.GrpcDescriptorSourceHybrid
	g.nodeUrl.GrpcConfig.DescriptorSetPath = writeDescriptorSet(t, timestamppb.File_google_protobuf_timestamp_proto)
	g.nodeUrl.GrpcConfig.ReflectionTimeout = time.Second

	md, err := g.resolver.MethodDescriptor(context.Background(), "grpc.health.v1.Health", "Check")
	require.NoError(t, err, "found on the first lookup")
	require.NotNil(t, md)
	require.Equal(t, int32(2), streams.total.Load(), "the list read and the lookup")
}

// In "hybrid" mode, when the node does not answer the first lookup's list read within the
// reflection-timeout, the lookup asks the node nothing more: the node carries the one stream, not a
// second opened as the first is given up.
func TestDescriptorResolver_AListReadTheNodeDoesNotAnswerIsTheFirstLookupsOnlyStream(t *testing.T) {
	conn, streams := startStreamCountingNode(t, true, 5*time.Second)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	g.nodeUrl.GrpcConfig.DescriptorSource = common.GrpcDescriptorSourceHybrid
	g.nodeUrl.GrpcConfig.DescriptorSetPath = writeDescriptorSet(t, timestamppb.File_google_protobuf_timestamp_proto)
	g.nodeUrl.GrpcConfig.ReflectionTimeout = 300 * time.Millisecond

	_, err := g.resolver.MethodDescriptor(context.Background(), "grpc.health.v1.Health", "Check")
	require.Error(t, err)
	require.Equal(t, int32(1), streams.total.Load(), "the list read only")
}

// In "hybrid" mode the node's list is read again once the read held is older than one
// reflection-timeout, as where the list decides: a service the node lists after the first read is
// named by the list within about one reflection-timeout, not held to the one-at-a-time turn for the
// connection's life. A read within the reflection-timeout is not repeated.
func TestDescriptorResolver_InHybridModeAListOlderThanTheReflectionTimeoutIsReadAgain(t *testing.T) {
	const memory = 300 * time.Millisecond
	conn, streams := startStreamCountingNode(t, true, 0)
	g := newGRPCConnOverServer(t, &slowReflectionServer{conn: conn})
	g.nodeUrl.GrpcConfig.DescriptorSource = common.GrpcDescriptorSourceHybrid
	g.nodeUrl.GrpcConfig.DescriptorSetPath = writeDescriptorSet(t, timestamppb.File_google_protobuf_timestamp_proto)
	g.nodeUrl.GrpcConfig.ReflectionTimeout = memory

	// The first read, before the node served the health service.
	g.resolver.noteServiceList([]string{"routertest.other.v1.Other"})
	time.Sleep(memory + 100*time.Millisecond)
	before := streams.total.Load()

	_, err := g.resolver.MethodDescriptor(context.Background(), "grpc.health.v1.Health", "Check")
	require.NoError(t, err)
	require.True(t, g.resolver.nodeListed("grpc.health.v1.Health"), "the lapsed list was read again")
	require.Equal(t, before+2, streams.total.Load(), "the list read and the lookup")

	_, err = g.resolver.lookupSymbol(context.Background(), "routertest.unknown.v1.Message")
	require.True(t, NodeSaysNotDescribed(err), "%v", err)
	require.Equal(t, before+3, streams.total.Load(), "within the reflection-timeout the list is not read again")
}
