package rpcsmartrouter

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

var (
	_ grpcproxy.ReflectionSource          = (*RPCSmartRouterServer)(nil)
	_ grpcproxy.ReflectionSnapshotFailure = (*RPCSmartRouterServer)(nil)
)

// snapshotFailureReporter is a snapshotter that can tell its last attempt to take a snapshot
// failed (routersession.GRPCDirectRPCConnection).
type snapshotFailureReporter interface {
	ReflectionSnapshotFailing() bool
}

// errNoReflectionSnapshotters is the reflection answer for a chain with no live
// gRPC endpoint to take a snapshot from.
var errNoReflectionSnapshotters = errors.New("no live gRPC endpoint to take a reflection snapshot from")

// ReflectionSnapshot implements grpcproxy.ReflectionSource.
func (rpcss *RPCSmartRouterServer) ReflectionSnapshot(ctx context.Context) (grpcproxy.ReflectionSnapshot, error) {
	if rpcss.sessionManager == nil {
		return nil, errNoReflectionSnapshotters
	}
	primaries, backups := orderSnapshotters(rpcss.sessionManager.GetAllDirectRPCEndpoints())
	snapshot, err := pickReflectionSnapshot(ctx, primaries, backups)
	if err != nil {
		return nil, err
	}
	return snapshot, nil
}

// ReflectionSnapshotFailing implements grpcproxy.ReflectionSnapshotFailure, over the endpoints
// ReflectionSnapshot reads: none of them holds a snapshot, and the last attempt of one of them to
// take one failed (MAG-4563).
func (rpcss *RPCSmartRouterServer) ReflectionSnapshotFailing() bool {
	if rpcss.sessionManager == nil {
		return false
	}
	primaries, backups := orderSnapshotters(rpcss.sessionManager.GetAllDirectRPCEndpoints())
	return snapshotsFailing(slices.Concat(primaries, backups))
}

// snapshotsFailing reports whether none of snapshotters holds a snapshot, and one of them says its
// last attempt to take one failed.
func snapshotsFailing(snapshotters []routersession.GRPCReflectionSnapshotter) bool {
	failing := false
	for _, snapshotter := range snapshotters {
		if snapshotter.PeekReflectionSnapshot() != nil {
			return false
		}
		if reporter, ok := snapshotter.(snapshotFailureReporter); ok && reporter.ReflectionSnapshotFailing() {
			failing = true
		}
	}
	return failing
}

// orderSnapshotters splits the endpoints' gRPC connections into primaries and
// backups, each in provider then address order, so the same endpoint is preferred
// every time.
//
// A url verification holds out of rotation gives the chain nothing (MAG-5134): its
// node is not proven to serve the chain, so neither the client's reflection nor the
// listener's decode registry, which reads the same snapshots, is taken from it while
// another url is admitted. With no url admitted the snapshots are read as before.
func orderSnapshotters(endpoints []*routersession.EndpointWithDirectConnection) (primaries, backups []routersession.GRPCReflectionSnapshotter) {
	if admitted := withoutVerificationHeldURLs(endpoints); len(admitted) > 0 {
		endpoints = admitted
	}
	endpoints = slices.Clone(endpoints)
	slices.SortFunc(endpoints, func(a, b *routersession.EndpointWithDirectConnection) int {
		return cmp.Or(cmp.Compare(a.ProviderAddress, b.ProviderAddress),
			cmp.Compare(a.Endpoint.NetworkAddress, b.Endpoint.NetworkAddress))
	})
	for _, endpoint := range endpoints {
		snapshotter, ok := endpoint.DirectConnection.(routersession.GRPCReflectionSnapshotter)
		if !ok {
			continue
		}
		if endpoint.Backup {
			backups = append(backups, snapshotter)
		} else {
			primaries = append(primaries, snapshotter)
		}
	}
	return primaries, backups
}

// withoutVerificationHeldURLs leaves out the endpoints at a url verification holds out of rotation
// at every endpoint (verification-inconclusive, MAG-5134), as the chain-tip vote does.
func withoutVerificationHeldURLs(endpoints []*routersession.EndpointWithDirectConnection) []*routersession.EndpointWithDirectConnection {
	all := make([]*routersession.Endpoint, 0, len(endpoints))
	for _, endpoint := range endpoints {
		if endpoint != nil {
			all = append(all, endpoint.Endpoint)
		}
	}
	held := routersession.URLsHeldAtEveryEndpoint(all, routersession.EndpointDisableVerificationInconclusive)
	if len(held) == 0 {
		return endpoints
	}
	admitted := make([]*routersession.EndpointWithDirectConnection, 0, len(endpoints))
	for _, endpoint := range endpoints {
		if endpoint == nil || endpoint.Endpoint == nil {
			continue
		}
		if _, isHeld := held[endpoint.Endpoint.NetworkAddress]; !isHeld {
			admitted = append(admitted, endpoint)
		}
	}
	return admitted
}

// pickReflectionSnapshot chooses the snapshot a reflection stream is answered from.
// The first current one in endpoint order wins, so consecutive streams get the same
// build, and nothing else is refreshed. With none current it serves the best one
// held while the primaries and the served endpoint refresh; with none held it waits
// for the first to be taken.
func pickReflectionSnapshot(ctx context.Context, primaries, backups []routersession.GRPCReflectionSnapshotter) (*routersession.GRPCReflectionSnapshot, error) {
	var best *routersession.GRPCReflectionSnapshot
	var bestFrom routersession.GRPCReflectionSnapshotter
	for _, snapshotter := range slices.Concat(primaries, backups) {
		held := snapshotter.PeekReflectionSnapshot()
		if held == nil {
			continue
		}
		if held.Current() {
			return held, nil
		}
		if best == nil || betterSnapshot(held, best) {
			best, bestFrom = held, snapshotter
		}
	}
	if best == nil {
		return awaitFirstSnapshot(ctx, primaries, backups)
	}
	bestFrom.ReflectionSnapshot()
	for _, primary := range primaries {
		primary.ReflectionSnapshot()
	}
	return best, nil
}

// betterSnapshot reports whether a beats b: complete before partial, then newer.
func betterSnapshot(a, b *routersession.GRPCReflectionSnapshot) bool {
	if a.Complete != b.Complete {
		return a.Complete
	}
	return a.Taken.After(b.Taken)
}

// awaitFirstSnapshot waits for the first snapshot any endpoint takes. The backups
// join the primaries once half of ctx's time has passed or every primary has
// failed, so a hung primary cannot starve them.
func awaitFirstSnapshot(ctx context.Context, primaries, backups []routersession.GRPCReflectionSnapshotter) (*routersession.GRPCReflectionSnapshot, error) {
	if len(primaries)+len(backups) == 0 {
		return nil, errNoReflectionSnapshotters
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type result struct {
		snapshot *routersession.GRPCReflectionSnapshot
		err      error
	}
	results := make(chan result, len(primaries)+len(backups))
	pending := 0
	ask := func(tier []routersession.GRPCReflectionSnapshotter) {
		for _, snapshotter := range tier {
			pending++
			go func() {
				snapshot, err := snapshotter.AwaitReflectionSnapshot(ctx)
				results <- result{snapshot, err}
			}()
		}
	}
	askBackups := func() {
		ask(backups)
		backups = nil
	}

	var halfway <-chan time.Time
	if deadline, ok := ctx.Deadline(); ok && len(backups) > 0 {
		halfway = time.After(time.Until(deadline) / 2)
	}
	ask(primaries)
	if pending == 0 {
		askBackups()
	}

	lastErr := errNoReflectionSnapshotters
	for pending > 0 {
		select {
		case r := <-results:
			pending--
			if r.err == nil {
				return r.snapshot, nil
			}
			lastErr = r.err
			if pending == 0 {
				askBackups()
			}
		case <-halfway:
			halfway = nil
			askBackups()
		}
	}
	return nil, lastErr
}
