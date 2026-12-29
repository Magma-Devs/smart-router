package routersession

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gogo/status"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

var MaxSessionsAllowedPerProvider = 1000 // Max number of sessions allowed per provider, configurable via flag

// MaxConsecutiveConnectionAttempts is the number of consecutive failed requests after which an
// endpoint is backed off (endpoint.Enabled = false) — the `bench-after` setting in
// FAILOVER-TASKS section 6. Configurable via --bench-after; see DefaultBenchAfter for the default
// and why it is what it is.
//
// A successful relay resets the counter (Endpoint.ResetHealth), so this is a consecutive-failure
// budget, not a lifetime total. Which failures count is decided by the fault axis, NOT by
// retryability — see common.RouterError.EndpointAtFault.
//
// A var rather than a const so the flag can set it. Written once at startup, before any relay is
// served, and read-only thereafter. The router reads the threshold through BenchAfter, which a test
// can override without writing this var.
var MaxConsecutiveConnectionAttempts uint64 = DefaultBenchAfter

// benchAfterOverride, when not zero, replaces MaxConsecutiveConnectionAttempts for every reader
// (BenchAfter). Only tests set it, through SwapBenchAfterForTest. A test changes the threshold while
// relay goroutines an earlier test left running may still read it, so the override is an atomic,
// as the relay hold-off registry's is (MAG-5383); a plain write to the var is a data race (MAG-5870).
var benchAfterOverride atomic.Uint64

// BenchAfter returns the consecutive-failure threshold in force: --bench-after
// (MaxConsecutiveConnectionAttempts), or a test's override.
func BenchAfter() uint64 {
	if threshold := benchAfterOverride.Load(); threshold != 0 {
		return threshold
	}
	return MaxConsecutiveConnectionAttempts
}

// SwapBenchAfterForTest makes threshold the value BenchAfter returns until the returned restore runs.
// For tests only: a router's threshold is --bench-after. Zero clears the override.
func SwapBenchAfterForTest(threshold uint64) (restore func()) {
	previous := benchAfterOverride.Swap(threshold)
	return func() { benchAfterOverride.Store(previous) }
}

// SetBenchAfter validates and applies the --bench-after threshold. Must be called before any relay
// is served.
//
// Zero would disable an endpoint on its very first failed request, which on a single-endpoint
// deployment reproduces the "No pairings" symptom the default exists to avoid. Rather than abort
// the router over one flag, an out-of-range value falls back to the default with a warning —
// matching how MinSelectionChance and the optimizer weights are handled.
func SetBenchAfter(value uint64) {
	if value == 0 {
		utils.FormatWarning("invalid --bench-after, falling back to the default", nil,
			utils.LogAttr("requested", value),
			utils.LogAttr("default", DefaultBenchAfter),
			utils.LogAttr("hint", "must be > 0; 0 would disable an endpoint on its first failed request"),
		)
		MaxConsecutiveConnectionAttempts = DefaultBenchAfter
		return
	}
	MaxConsecutiveConnectionAttempts = value
}

const (
	// DefaultBenchAfter is the default for MaxConsecutiveConnectionAttempts.
	//
	// It was raised from 5 to 50 alongside removing the per-socket health gate: with that gate gone
	// the (often sole) direct endpoint must not be disabled too eagerly on a transient blip, since
	// disabling the only endpoint reproduces the "No pairings" symptom until an epoch or a
	// successful relay re-enables it.
	//
	// Inherited rather than derived, and worth revisiting on production evidence: 50 was chosen to
	// protect a single-endpoint deployment against transport blips, before the counter could see
	// node errors at all. Now that it can, the same number covers a strictly larger set of
	// failures.
	DefaultBenchAfter uint64 = 50
	// maxReenableProbeFlaps caps how far the probe's re-enable hysteresis escalates when an endpoint
	// keeps passing cheap polls (which drive re-enable) but failing real relays (which drive the
	// disable above). Each such re-enable→re-disable flap escalates the next re-enable's K by a power
	// of two (reEnableAfterK << flaps); with the default K=3 that is 3 → 6 → 12 cycles. Capped at 2 so
	// even a perpetually-flapping endpoint is re-probed within a bounded window (~60s at a 5s cadence)
	// — deliberately far below the ~15-minute epoch re-probe, so the dampening never parks a node that
	// is genuinely healthy for cheap traffic. A successful relay (Endpoint.ResetHealth) decays it to 0.
	maxReenableProbeFlaps uint64 = 2
	// probeReenableTrialBudget is the consecutive-relay-failure budget granted by a PROBE re-enable
	// (RecordProbeVerdict), replacing the full MaxConsecutiveConnectionAttempts
	// reset. A probe-granted re-enable rests on cheap-poll evidence,
	// not on real traffic, so a still-broken endpoint must fall back out of rotation after a handful of
	// real failures — not after burning another 50 client requests (MAG-2550). A successful real relay
	// (Endpoint.ResetHealth) upgrades the endpoint to the full budget.
	probeReenableTrialBudget uint64 = 3
	// stickyDownAfterFailures is how many client requests in a row a url has to fail, with its last
	// health poll failing too, before a sticky session leaves it (Endpoint.isDown). It is as many as
	// a url the probe has just let back in gets.
	stickyDownAfterFailures = probeReenableTrialBudget
	// endpointDisableWarningWindow is how close to MaxConsecutiveConnectionAttempts an endpoint has
	// to be before each further failure leaves a breadcrumb (MAG-2599). Disabling every endpoint of
	// a provider is what blocks the provider, and before this the approach was silent: the first
	// sign was the disable itself, then the block, with nothing in between to explain them.
	//
	// Bounded on purpose — at most this many lines per disable episode, at DEBUG — so a busy router
	// with one failing endpoint does not pay a line per failed relay. 10 of a 50-failure budget is
	// the last fifth, and it also covers the whole trial budget a probe re-enable grants
	// (probeReenableTrialBudget leaves the counter at 47), so a flapping endpoint is visible from
	// its first post-probe failure.
	endpointDisableWarningWindow                     uint64 = 10
	TimeoutForEstablishingAConnection                       = 1500 * time.Millisecond // 1.5 seconds
	MaximumNumberOfFailuresAllowedPerConsumerSession        = 15
	RelayNumberIncrement                                    = 1
)

func IsSessionSyncLoss(err error) bool {
	code := status.Code(err)
	return code == codes.Code(SessionOutOfSyncGRPCCode) || errors.Is(err, SessionOutOfSyncError)
}

// ConnectGRPCClient dials a router-side gRPC service (the cache server; the provider
// relay path) blocking, through the same option builder the upstream dialers use, so
// the receive-size cap and the TLS rules are the ones every other channel has. The two
// booleans are the whole configuration such a service takes: no auth-headers, no CA.
func ConnectGRPCClient(ctx context.Context, address string, allowInsecure bool, skipTLS bool) (*grpc.ClientConn, error) {
	nodeUrl := common.NodeUrl{Url: address, AuthConfig: common.AuthConfig{UseTLS: !skipTLS, AllowInsecure: allowInsecure}}

	var dialer func(ctx context.Context, addr string) (net.Conn, error)
	if strings.HasPrefix(address, common.UnixSocketPrefix) {
		socketPath := strings.TrimPrefix(address, common.UnixSocketPrefix)
		dialer = func(ctx context.Context, addr string) (net.Conn, error) {
			return net.Dial("unix", socketPath)
		}
	} else {
		dialer = func(ctx context.Context, addr string) (net.Conn, error) {
			return net.Dial("tcp", addr)
		}
	}

	opts := nodeUrl.GRPCDialOptions(nodeUrl.AuthConfig.GRPCTransportCredentials(!skipTLS), grpc.WithBlock(), grpc.WithContextDialer(dialer))
	return grpc.DialContext(ctx, address, opts...)
}

func GenerateSelfSignedCertificate() (tls.Certificate, error) {
	// Generate a private key
	utils.FormatWarning("Warning: Using Self signed certificate is not recommended, this will not allow https connections to be established", nil)
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return tls.Certificate{}, err
	}

	// Create a self-signed certificate template
	template := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localhost"},
		NotBefore:             time.Now(),
		NotAfter:              time.Now().AddDate(1, 0, 0), // Valid for 1 year
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}

	// Generate the self-signed certificate using the private key and template
	derBytes, err := x509.CreateCertificate(rand.Reader, &template, &template, &privateKey.PublicKey, privateKey)
	if err != nil {
		return tls.Certificate{}, err
	}

	// Create a tls.Certificate using the private key and certificate bytes
	cert := tls.Certificate{
		Certificate: [][]byte{derBytes},
		PrivateKey:  privateKey,
	}

	return cert, nil
}

func GetCaCertificate(serverCertPath, serverKeyPath string) (*tls.Config, error) {
	serverCert, err := tls.LoadX509KeyPair(serverCertPath, serverKeyPath)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		ClientAuth:   tls.NoClientCert,
		Certificates: []tls.Certificate{serverCert},
	}, nil
}

func GetSelfSignedConfig() (*tls.Config, error) {
	cert, err := GenerateSelfSignedCertificate()
	if err != nil {
		return nil, utils.FormatError("failed to generate TLS certificate", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
	}, nil
}

func GetTlsConfig(networkAddress NetworkAddressData) *tls.Config {
	var tlsConfig *tls.Config
	var err error
	if networkAddress.CertPem != "" {
		utils.FormatInfo("Running with TLS certificate", utils.Attribute{Key: "cert", Value: networkAddress.CertPem}, utils.Attribute{Key: "key", Value: networkAddress.KeyPem})
		tlsConfig, err = GetCaCertificate(networkAddress.CertPem, networkAddress.KeyPem)
		if err != nil {
			utils.FormatFatal("failed to generate TLS certificate", err)
		}
	} else {
		tlsConfig, err = GetSelfSignedConfig()
		if err != nil {
			utils.FormatFatal("failed GetSelfSignedConfig", err)
		}
	}
	return tlsConfig
}
