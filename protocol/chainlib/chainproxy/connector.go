package chainproxy

//
// Right now this is only for Ethereum
// TODO: make this into a proper connection pool that supports
// the chainproxy interface

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/sigs"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	ParallelConnectionsFlag                    = "parallel-connections"
	GRPCUseTls                                 = "use-tls"
	GRPCAllowInsecureConnection                = "allow-insecure-connection"
	MaximumNumberOfParallelConnectionsAttempts = 10
)

// NumberOfParallelConnections is the DEFAULT pool size — the default value of the
// --parallel-connections flag. It is configuration, not state, and const is what
// makes that a guarantee rather than a convention: no future caller can reintroduce
// the write below, because the assignment no longer compiles.
//
// It used to be both. NewConnector and NewGRPCConnector each wrote it with their own
// nConns, and GRPCConnector.ReturnRpc read it back as "the number we started with",
// so a connector's idle-trim threshold was whichever connector happened to be built
// last, process-wide. With one connector that is invisible; with two it is a data
// race (MAG-2538 tears a verification connector down while the next is constructed),
// and across differing nConns it trims the wrong pool. Capacity belongs to a
// connector, so it now lives on the connector.
const NumberOfParallelConnections uint = 10

// Connector manages HTTP/JSON-RPC connections to blockchain nodes.
// For HTTP connections, a single shared rpcclient.Client is used since
// http.Client is goroutine-safe and handles connection pooling internally.
// This design eliminates lock contention and maximizes connection reuse.
type Connector struct {
	client        *rpcclient.Client // Single shared client - goroutine safe
	nodeUrl       common.NodeUrl
	hashedNodeUrl string
	closed        int32 // atomic flag to track if connector is closed
}

func HashURL(url string) string {
	// Convert the URL string to bytes
	urlBytes := []byte(url)

	// Hash the URL using the HashMsg function
	hashedBytes := sigs.HashMsg(urlBytes)

	// Encode the hashed bytes to a hex string for easier sharing
	return hex.EncodeToString(hashedBytes)
}

// NewConnector creates a new HTTP/JSON-RPC connector.
// Note: The nConns parameter is ignored for HTTP connections since a single
// shared client is used (http.Client is goroutine-safe and handles connection
// pooling internally). The parameter is kept for API compatibility with
// gRPC connector which still uses connection pooling.
func NewConnector(ctx context.Context, nConns uint, nodeUrl common.NodeUrl) (*Connector, error) {
	// nConns is deliberately not recorded anywhere: HTTP pools inside http.Transport.
	// This used to assign NumberOfParallelConnections "for the gRPC connector", which
	// made building an HTTP connector silently reset an unrelated gRPC connector's
	// idle-trim threshold — and race its ReturnRpc. That constant is now const, so
	// the assignment cannot come back.
	connector := &Connector{
		nodeUrl:       nodeUrl,
		hashedNodeUrl: HashURL(nodeUrl.Url),
	}

	// Create a single shared client - it's goroutine-safe and handles
	// connection pooling via the shared http.Transport
	rpcClient, err := connector.createConnection(ctx, nodeUrl)
	if err != nil {
		return nil, fmt.Errorf("failed to create connection: %w, endpoint: %s", metrics.NodeError(err, "", nodeUrl.Url), metrics.NodeLogName("", nodeUrl.Url))
	}

	connector.client = rpcClient
	utils.FormatDebug("Created "+connectorTransport(nodeUrl.Url)+" connector with shared client",
		utils.Attribute{Key: "endpoint", Value: metrics.NodeLogName("", connector.nodeUrl.Url)})

	// Start the connector loop to handle graceful shutdown
	go connector.connectorLoop(ctx)

	return connector, nil
}

// connectorTransport names what a connector dials, for its log lines: rpcclient
// dials a ws(s) url as a websocket and anything else over HTTP.
func connectorTransport(rawURL string) string {
	lower := strings.ToLower(rawURL)
	if strings.HasPrefix(lower, "ws://") || strings.HasPrefix(lower, "wss://") {
		return "WebSocket"
	}
	return "HTTP"
}

func (connector *Connector) getRpcClient(ctx context.Context, nodeUrl common.NodeUrl) (*rpcclient.Client, error) {
	authPathNodeUrl := nodeUrl.AuthConfig.AddAuthPath(nodeUrl.Url)
	// origin used for auth header in the websocket case
	authHeaders := nodeUrl.GetAuthHeaders()
	rpcClient, err := rpcclient.DialContext(ctx, authPathNodeUrl, authHeaders)
	if err != nil {
		return nil, err
	}
	nodeUrl.SetAuthHeaders(ctx, rpcClient.SetHeader)
	return rpcClient, nil
}

func (connector *Connector) createConnection(ctx context.Context, nodeUrl common.NodeUrl) (*rpcclient.Client, error) {
	var rpcClient *rpcclient.Client
	var err error

	for attempt := 1; attempt <= MaximumNumberOfParallelConnectionsAttempts; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		timeout := common.AverageWorldLatency * (1 + time.Duration(attempt))
		nctx, cancel := nodeUrl.LowerContextTimeoutWithDuration(ctx, timeout)
		rpcClient, err = connector.getRpcClient(nctx, nodeUrl)
		cancel()

		if err == nil {
			return rpcClient, nil
		}

		utils.FormatDebug("Failed to create connection, retrying",
			utils.Attribute{Key: "attempt", Value: attempt},
			utils.Attribute{Key: "error", Value: metrics.NodeError(err, "", nodeUrl.Url).Error()},
			utils.Attribute{Key: "endpoint", Value: metrics.NodeLogName("", nodeUrl.Url)})
	}

	return nil, utils.FormatError("Failed to create connection after max attempts",
		metrics.NodeError(err, "", nodeUrl.Url), utils.Attribute{Key: "endpoint", Value: metrics.NodeLogName("", nodeUrl.Url)})
}

func (connector *Connector) connectorLoop(ctx context.Context) {
	<-ctx.Done()
	utils.FormatDebug(connectorTransport(connector.nodeUrl.Url)+" connector shutting down", utils.Attribute{Key: "endpoint", Value: metrics.NodeLogName("", connector.nodeUrl.Url)})
	connector.Close()
}

// Close closes the connector and its underlying client.
func (connector *Connector) Close() {
	// Use atomic to ensure we only close once
	if !atomic.CompareAndSwapInt32(&connector.closed, 0, 1) {
		return // Already closed
	}

	if connector.client != nil {
		connector.client.Close()
	}
}

// getting hashed url from connection. this is never changed. so its not locked.
func (connector *Connector) GetUrlHash() string {
	return connector.hashedNodeUrl
}

// GetRpc returns the shared RPC client.
// The client is goroutine-safe and handles connection pooling internally,
// so no locking or pool management is needed.
// The 'block' parameter is kept for API compatibility but is not used.
func (connector *Connector) GetRpc(ctx context.Context, block bool) (*rpcclient.Client, error) {
	if atomic.LoadInt32(&connector.closed) == 1 {
		return nil, errors.New("connector is closed")
	}
	return connector.client, nil
}

// ReturnRpc is a no-op for HTTP connections.
// The shared client is goroutine-safe and doesn't need to be "returned".
// This method exists for API compatibility.
func (connector *Connector) ReturnRpc(rpc *rpcclient.Client) {
	// No-op: HTTP clients are goroutine-safe and shared.
	// Connection pooling is handled by the underlying http.Transport.
}

type GRPCConnector struct {
	lock        sync.RWMutex
	freeClients []*grpc.ClientConn
	usedClients int64
	credentials credentials.TransportCredentials
	nodeUrl     common.NodeUrl
	// logURL is the node url as configured, which the connector's lines name by its fingerprint
	// (logName): the url label of its per-url series. nodeUrl is the url it dials, which a caller
	// may have rewritten (the direct gRPC connection takes its scheme off).
	logURL string

	// observer is told about the connections the connector's channels open; nil for none.
	observer common.UpstreamConnObserver

	// capacity is the pool size this connector was built with — the nConns its
	// caller asked for, not whatever the last-constructed connector asked for.
	// ReturnRpc trims idle clients against it.
	//
	// Written once in NewGRPCConnector before the connector is published and never
	// again, so readers need no synchronization beyond the happens-before that
	// publishing already gives them.
	capacity uint

	// closed is set by Close and never cleared. Unlike the HTTP Connector's atomic
	// flag it is guarded by lock, because every reader already holds lock: that
	// makes "is the pool alive" and "take a client" a single atomic step, which a
	// separate atomic could not guarantee.
	closed bool
}

// ErrGRPCConnectorClosed is returned by GetRpc once Close has run. The HTTP
// Connector has always reported this; GRPCConnector had no closed state at all,
// so callers racing a Close either blocked forever on a pool that would never
// refill or had their retry goroutines repopulate it (MAG-2808).
var ErrGRPCConnectorClosed = errors.New("grpc connector is closed")

// NewGRPCConnector builds a pooled gRPC connector.
//
// The two contexts are deliberately separate, because a single one was three
// different things at once and callers could only get two of them right
// (MAG-2808):
//
//	lifetimeCtx  owns the pool. connectorLoop parks on it and closes the connector
//	             when it ends, and the async fill dials under it — that fill is
//	             background work which should finish, not work that belongs to
//	             whoever happened to call this.
//	dialCtx      bounds ONLY the initial blocking dial below, which runs in the
//	             caller's critical path. It is the caller's own deadline, so a
//	             relay does not wait materially past the point it would have given
//	             up anyway.
//
// Callers with nothing to distinguish (a startup path, where the process's
// context is both) pass the same context twice. Callers building a pool inside a
// request — the direct-RPC path — must NOT: passing the request's context as
// lifetimeCtx tears the pool down the moment that request returns.
func NewGRPCConnector(lifetimeCtx, dialCtx context.Context, nConns uint, nodeUrl common.NodeUrl) (*GRPCConnector, error) {
	return NewGRPCConnectorFor(lifetimeCtx, dialCtx, nConns, nodeUrl, nodeUrl.Url, nil)
}

// NewGRPCConnectorFor is NewGRPCConnector for a nodeUrl whose Url a caller rewrote to dial it:
// configuredURL is the url as configured, which the connector's lines name by its fingerprint.
// observer is told about the connections the pool opens; nil for none.
func NewGRPCConnectorFor(lifetimeCtx, dialCtx context.Context, nConns uint, nodeUrl common.NodeUrl, configuredURL string, observer common.UpstreamConnObserver) (*GRPCConnector, error) {
	connector := &GRPCConnector{
		freeClients: make([]*grpc.ClientConn, 0, nConns),
		nodeUrl:     nodeUrl,
		logURL:      configuredURL,
		observer:    observer,
		capacity:    nConns,
	}

	// MAG-2218: warn once per connector, not per dial. createConnection may still upgrade an
	// unconfigured endpoint to TLS on retry, so this reflects the configured intent.
	connector.namedNodeUrl().TokenOverInsecureWarning(nodeUrl.AuthConfig.GetUseTls() || strings.HasPrefix(nodeUrl.Url, "grpcs://"))

	rpcClient, err := connector.createConnection(dialCtx, nodeUrl, connector.numberOfFreeClients())
	if err != nil {
		// The line names the node by the configured url's fingerprint. The error keeps the node as Go
		// wrote it: the caller names it, by provider where it holds one.
		utils.FormatError("grpc failed to create the first connection", connector.nodeError(err), utils.Attribute{Key: "endpoint", Value: connector.logName()})
		return nil, utils.FormatErrorSilent("grpc failed to create the first connection", err)
	}
	connector.addClient(rpcClient)
	go addClientsAsynchronouslyGrpc(lifetimeCtx, connector, nConns-1, nodeUrl)
	return connector, nil
}

// GRPCConnectorInterface is what the gRPC chain proxy and the direct gRPC connection
// need of a GRPCConnector: a pooled client to borrow and hand back, and a way to close
// the pool. It is the seam their tests substitute, declared once here rather than once
// per user.
type GRPCConnectorInterface interface {
	GetRpc(ctx context.Context, block bool) (*grpc.ClientConn, error)
	ReturnRpc(rpc *grpc.ClientConn)
	Close()
}

// dialOptions is every dial this connector makes: the shared options for the endpoint
// (common.NodeUrl.GRPCDialOptions) with the transport decided here, dialled blocking so a
// caller waiting on a pool refill fails fast on an unreachable node. The status-frame handler
// is what tells a node's status from one grpc-go wrote for a broken connection
// (common.GRPCStatusFrame).
func (connector *GRPCConnector) dialOptions(transport grpc.DialOption) []grpc.DialOption {
	return connector.namedNodeUrl().GRPCDialOptions(transport, grpc.WithBlock(), common.GRPCStatusFrameDialOption())
}

// dial opens one channel to addr over the transport creds give, and waits until it is up or ctx ends.
func (connector *GRPCConnector) dial(ctx context.Context, addr string, creds credentials.TransportCredentials) (*grpc.ClientConn, error) {
	trace := common.TraceGRPCDial(connector.observer)
	conn, err := grpc.DialContext(ctx, addr, connector.dialOptions(grpc.WithTransportCredentials(trace.Credentials(creds)))...)
	trace.Done(err)
	return conn, err
}

// namedNodeUrl is the connector's nodeUrl with the configured url, for the NodeUrl methods that
// log a line naming it (the dial options' header check, the plaintext-token warning). They read
// nothing else of the url.
func (connector *GRPCConnector) namedNodeUrl() *common.NodeUrl {
	named := connector.nodeUrl
	named.Url = connector.logURL
	return &named
}

// logName names the node in the connector's lines by the configured url's fingerprint
// (metrics.NodeLogName), the url label of its per-url series.
func (connector *GRPCConnector) logName() string {
	return metrics.NodeLogName("", connector.logURL)
}

// nodeError is err with the node named as logName names it (metrics.NodeError).
func (connector *GRPCConnector) nodeError(err error) error {
	return metrics.NodeError(err, "", connector.logURL)
}

func (connector *GRPCConnector) setCredentials(credentials credentials.TransportCredentials) {
	connector.lock.Lock() // add connection to free list.
	defer connector.lock.Unlock()
	connector.credentials = credentials
}

func (connector *GRPCConnector) getCredentials() credentials.TransportCredentials {
	connector.lock.RLock() // add connection to free list.
	defer connector.lock.RUnlock()
	return connector.credentials
}

// TransportIsSecure reports whether the pool dials the node with TLS: the endpoint asked for it
// (grpcs://, use-tls), or createConnection found a grpc:// endpoint that serves TLS and upgraded it.
// A client that reaches the same node outside the pool (the gRPC transaction client) reads the
// transport here, so it speaks what the node serves.
func (connector *GRPCConnector) TransportIsSecure() bool {
	return connector.getCredentials() != nil
}

func (connector *GRPCConnector) getTransportCredentials() credentials.TransportCredentials {
	creds := connector.getCredentials()
	if creds != nil {
		return creds
	}
	return insecure.NewCredentials()
}

// grpcDialAddress converts a configured node URL into what grpc.DialContext expects.
// DialContext takes host:port; the grpc:// / grpcs:// prefixes are a config-time
// convention enforced by one rule at boot and on every relay (see
// protocol/routersession/direct_rpc_connection.go GRPCNodeURLError). The grpcs:// form also
// implies TLS.
//
// EVERY dial site must go through this. increaseNumberOfClients used to dial the raw
// configured URL while createConnection stripped the scheme locally, so a grpcs://
// endpoint opened its first connection and then could never refill its pool: GetRpc
// spawns a refill every 50ms while a caller waits, each one failed on the unresolvable
// scheme-prefixed target, and the caller blocked until its context expired. On a
// one-connection pool whose single client is held for reflection, that is every relay
// (MAG-2333).
func grpcDialAddress(url string) (addr string, impliesTLS bool) {
	if strings.HasPrefix(url, "grpcs://") {
		return strings.TrimPrefix(url, "grpcs://"), true
	}
	return strings.TrimPrefix(url, "grpc://"), false
}

func (connector *GRPCConnector) increaseNumberOfClients(ctx context.Context, numberOfFreeClients int) {
	utils.FormatDebug("increasing number of clients", utils.Attribute{Key: "numberOfFreeClients", Value: numberOfFreeClients},
		utils.Attribute{Key: "endpoint", Value: connector.logName()})
	if connector.isClosed() {
		return // the pool is being torn down; dialing now would only resurrect it
	}
	var grpcClient *grpc.ClientConn
	var err error
	for connectionAttempt := 0; connectionAttempt < MaximumNumberOfParallelConnectionsAttempts; connectionAttempt++ {
		nctx, cancel := connector.nodeUrl.LowerContextTimeoutWithDuration(ctx, common.AverageWorldLatency*2)
		dialAddr, _ := grpcDialAddress(connector.nodeUrl.Url)
		grpcClient, err = connector.dial(nctx, dialAddr, connector.getTransportCredentials())
		if err != nil {
			utils.FormatDebug("increaseNumberOfClients, Could not connect to the node, retrying", []utils.Attribute{{Key: "err", Value: connector.nodeError(err).Error()}, {Key: "Number Of Attempts", Value: connectionAttempt}, {Key: "endpoint", Value: connector.logName()}}...)
			cancel()
			continue
		}
		cancel()

		connector.lock.Lock() // add connection to free list.
		defer connector.lock.Unlock()
		if connector.closed {
			// Close drained the pool while this dial was in flight. Appending now
			// would hand a live client to a closed connector that nobody will ever
			// borrow from again, so close it here instead.
			grpcClient.Close()
			return
		}
		connector.freeClients = append(connector.freeClients, grpcClient)
		return
	}
	utils.FormatDebug("increasing number of clients failed")
}

func (connector *GRPCConnector) GetRpc(ctx context.Context, block bool) (*grpc.ClientConn, error) {
	connector.lock.Lock()
	defer connector.lock.Unlock()

	if connector.closed {
		return nil, ErrGRPCConnectorClosed
	}

	numberOfFreeClients := len(connector.freeClients)
	if numberOfFreeClients <= int(connector.usedClients) { // if we reached half of the free clients start creating new connections
		go connector.increaseNumberOfClients(ctx, numberOfFreeClients) // increase asynchronously the free list.
	}

	if numberOfFreeClients == 0 {
		if !block {
			return nil, errors.New("out of clients")
		}
		// Wait for the async fill to produce a client. Both exits below are new:
		// this loop used to spin unconditionally, so a caller waiting on a pool
		// that would never refill was stuck forever even after its context was
		// cancelled, and the goroutines it kept spawning could repopulate a pool
		// Close had just drained (MAG-2808).
		for {
			connector.lock.Unlock()
			// if we reached 0 connections we need to create more connections
			// before sleeping, increase asynchronously the free list.
			go connector.increaseNumberOfClients(ctx, numberOfFreeClients)

			var ctxDone bool
			select {
			case <-ctx.Done():
				ctxDone = true
			case <-time.After(50 * time.Millisecond):
			}

			connector.lock.Lock()
			if ctxDone {
				return nil, fmt.Errorf("waiting for a free grpc client: %w", ctx.Err())
			}
			if connector.closed {
				return nil, ErrGRPCConnectorClosed
			}
			numberOfFreeClients = len(connector.freeClients)
			if numberOfFreeClients != 0 {
				break
			}
		}
	}

	ret := connector.freeClients[0]
	connector.usedClients++
	connector.freeClients = connector.freeClients[1:]

	return ret, nil
}

func (connector *GRPCConnector) ReturnRpc(rpc *grpc.ClientConn) {
	connector.lock.Lock()
	defer connector.lock.Unlock()

	// The decrement happens on every path below, including the nil handback: Close
	// is blocked waiting for usedClients to reach zero, so skipping it would leave
	// teardown spinning forever.
	connector.usedClients--
	if rpc == nil {
		// Defensive — a successful GetRpc never yields nil, and callers must not
		// hand back what they did not borrow. Checked once here so no path below
		// dereferences it.
		return
	}
	if connector.closed {
		// Drop the conn rather than appending it to a pool that is being torn down,
		// which would leave a live client behind.
		rpc.Close()
		return
	}
	if len(connector.freeClients) > (int(connector.usedClients) + int(connector.capacity) /* the number THIS connector started with */) {
		rpc.Close() // close connection
		return      // return without appending back to decrease idle connections
	}
	connector.freeClients = append(connector.freeClients, rpc)
}

func (connector *GRPCConnector) connectorLoop(ctx context.Context) {
	<-ctx.Done()
	log.Println("connectorLoop ctx.Done")
	connector.Close()
}

func (connector *GRPCConnector) Close() {
	for i := 0; ; i++ {
		connector.lock.Lock()
		// Mark closed under the same lock GetRpc, ReturnRpc and
		// increaseNumberOfClients take. From here on no client can be handed out
		// and no in-flight dial can refill the pool we are about to drain, so the
		// usedClients wait below is guaranteed to make progress.
		connector.closed = true
		for i := 0; i < len(connector.freeClients); i++ {
			connector.freeClients[i].Close()
		}
		connector.freeClients = []*grpc.ClientConn{}

		if connector.usedClients > 0 {
			if i > 10 {
				utils.FormatError("stuck while closing grpc connector", nil, utils.LogAttr("freeClients", connector.freeClients), utils.LogAttr("usedClients", connector.usedClients))
			}
			connector.lock.Unlock()
			time.Sleep(100 * time.Millisecond)
		} else {
			connector.lock.Unlock()
			break
		}
	}
}

// addClientsAsynchronouslyGrpc fills the pool behind the caller and then hands the
// connector to connectorLoop. Both halves run under lifetimeCtx, never the dial
// context: the fill is background work that should finish even after the caller
// has moved on, and connectorLoop parked on a caller's context is precisely the
// bug MAG-2808 fixed.
func addClientsAsynchronouslyGrpc(lifetimeCtx context.Context, connector *GRPCConnector, nConns uint, nodeUrl common.NodeUrl) {
	for i := uint(0); i < nConns; i++ {
		if connector.isClosed() {
			break // Close is draining; further dials would only be thrown away
		}
		rpcClient, err := connector.createConnection(lifetimeCtx, nodeUrl, connector.numberOfFreeClients())
		if err != nil {
			break
		}
		connector.addClient(rpcClient)
	}
	if (connector.numberOfFreeClients() + connector.numberOfUsedClients()) == 0 {
		if connector.isClosed() {
			// A connector closed this early legitimately has no clients — Close
			// drained them. Reaching the fatal below would turn an ordinary
			// teardown during startup into a process exit.
			utils.FormatWarning("gRPC connector closed before the async fill finished", nil,
				utils.LogAttr("endpoint", connector.logName()),
			)
		} else if lifetimeCtx.Err() != nil {
			// Probe-scoped ctx (validateProvider, etc.) was cancelled before
			// the async fill produced any client. Caller will treat the
			// returned error as a probe failure; the process must not exit.
			utils.FormatWarning("gRPC connector aborted before any connection was built", lifetimeCtx.Err(),
				utils.LogAttr("endpoint", connector.logName()),
			)
		} else {
			utils.FormatFatal("Could not create any connections to the node check address", nil,
				utils.Attribute{Key: "endpoint", Value: connector.logName()},
			)
		}
	}
	// Read the count through the locked accessor: addClient / GetRpc mutate freeClients under the lock
	// concurrently, so a bare len(connector.freeClients) here is a data race.
	go connector.connectorLoop(lifetimeCtx)
}

func (connector *GRPCConnector) addClient(client *grpc.ClientConn) {
	connector.lock.Lock()
	defer connector.lock.Unlock()
	if connector.closed {
		// The startup fill is still running while Close drains. Appending here
		// would refill the pool behind Close's back, exactly as the retry path in
		// increaseNumberOfClients could (MAG-2808).
		client.Close()
		return
	}
	connector.freeClients = append(connector.freeClients, client)
}

func (connector *GRPCConnector) isClosed() bool {
	connector.lock.RLock()
	defer connector.lock.RUnlock()
	return connector.closed
}

func (connector *GRPCConnector) numberOfFreeClients() int {
	connector.lock.RLock()
	defer connector.lock.RUnlock()
	return len(connector.freeClients)
}

func (connector *GRPCConnector) numberOfUsedClients() int {
	// Read under the lock, NOT via atomic: every other access to usedClients (GetRpc/ReturnRpc/Close)
	// is a plain read/write under connector.lock. A lone atomic.Load here doesn't synchronize with
	// those mutex-protected writes (atomic and mutex are different happens-before domains), so it
	// raced GetRpc's usedClients++ under -race. Match numberOfFreeClients().
	connector.lock.RLock()
	defer connector.lock.RUnlock()
	return int(connector.usedClients)
}

func (connector *GRPCConnector) createConnection(ctx context.Context, nodeUrl common.NodeUrl, currentNumberOfConnections int) (*grpc.ClientConn, error) {
	// Auto-enable TLS on the local nodeUrl copy when the scheme implies it, so config
	// can rely on the scheme alone.
	addr, impliesTLS := grpcDialAddress(nodeUrl.Url)
	if impliesTLS {
		nodeUrl.AuthConfig.UseTLS = true
	}
	var rpcClient *grpc.ClientConn
	var err error
	numberOfConnectionAttempts := 0

	var credentialsToConnect credentials.TransportCredentials = nil
	// in the case the grpc server needs to connect using tls, but we haven't set credentials yet, should only happen once
	if nodeUrl.AuthConfig.GetUseTls() && connector.getCredentials() == nil {
		// this will allow us to use self signed certificates in development.
		connector.setCredentials(credentials.NewTLS(nodeUrl.AuthConfig.TLSConfig()))
	}

	for {
		numberOfConnectionAttempts += 1
		if numberOfConnectionAttempts > MaximumNumberOfParallelConnectionsAttempts {
			err = utils.FormatError("Reached maximum number of parallel connections attempts, consider decreasing number of connections",
				nil, utils.Attribute{Key: "Currently Connected", Value: currentNumberOfConnections})
			return nil, err
		}
		if ctx.Err() != nil {
			// Don't Close() the connector — that wipes the existing pool.
			// One probe's cancellation must not destroy connections that
			// other callers are still using. Just stop dialling more and
			// return the error.
			return nil, ctx.Err()
		}
		nctx, cancel := connector.nodeUrl.LowerContextTimeoutWithDuration(ctx, common.AverageWorldLatency*2)
		rpcClient, err = connector.dial(nctx, addr, connector.getTransportCredentials())
		cancel()
		if err == nil {
			return rpcClient, nil
		}

		// in case the provider didn't set TLS config and there are no active connections will do a retry with secure connection in case the endpoint is secure
		if connector.getCredentials() == nil && connector.numberOfFreeClients()+connector.numberOfUsedClients() == 0 {
			if credentialsToConnect == nil {
				credentialsToConnect = credentials.NewTLS(nodeUrl.AuthConfig.TLSConfig())
			}
			nctx, cancel := connector.nodeUrl.LowerContextTimeoutWithDuration(ctx, common.AverageWorldLatency*2)
			var errNew error
			rpcClient, errNew = connector.dial(nctx, addr, credentialsToConnect)
			cancel()
			if errNew == nil {
				// this means our endpoint is TLS, and we support upgrading even if the config didn't explicitly say it
				utils.FormatDebug("upgraded TLS connection for grpc instead of insecure", utils.LogAttr("endpoint", connector.logName()))
				connector.setCredentials(credentialsToConnect)
				return rpcClient, nil
			}
		}
		utils.FormatWarning("grpc could not connect to the node, retrying", connector.nodeError(err), []utils.Attribute{{
			Key: "Current Number Of Connections", Value: currentNumberOfConnections,
		}, {Key: "Number Of Attempts Remaining", Value: numberOfConnectionAttempts}, {Key: "endpoint", Value: connector.logName()}}...)
	}
}
