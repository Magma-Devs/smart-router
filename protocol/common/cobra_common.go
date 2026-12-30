package common

import (
	"time"

	"github.com/magma-Devs/smart-router/utils"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

const (
	RollingLogLevelFlag        = "rolling-log-level"
	RollingLogMaxSizeFlag      = "rolling-log-max-size"
	RollingLogMaxAgeFlag       = "rolling-log-max-age"
	RollingLogBackupsFlag      = "rolling-log-backups"
	RollingLogFileLocationFlag = "rolling-log-file-location"
	RollingLogFormat           = "rolling-log-format"
)

const (
	ProcessStartLogText = "Process Started"
	// cors related flags
	CorsHeadersFlag         = "cors-headers"           // comma separated list of headers, or * for all, default simple cors specification headers
	CorsCredentialsFlag     = "cors-credentials"       // comma separated list of headers, or * for all, default simple cors specification headers
	CorsOriginFlag          = "cors-origin"            // * for all (default), one origin, or a comma separated list (a listed request Origin is echoed back, see CORSAllowOrigin)
	CorsMethodsFlag         = "cors-methods"           // comma separated list of methods, default "GET,POST,PUT,DELETE,OPTIONS"
	CorsExposeHeadersFlag   = "cors-expose-headers"    // comma separated list of response headers to expose to the browser (Access-Control-Expose-Headers), or * for all. Empty = none exposed (browsers can then only read simple response headers).
	CDNCacheDurationFlag    = "cdn-cache-duration"     // how long to cache the preflight response default 24 hours (in seconds) "86400"
	RelaysHealthEnableFlag  = "relays-health-enable"   // enable relays health check, default true
	RelayHealthIntervalFlag = "relays-health-interval" // interval between each relay health check, default 5m
	// interval between relay health checks while a chain is unhealthy, default 15s. Recovery of an
	// unhealthy chain is only ever discovered by the health probe (a not-ready pod receives no real
	// relays), so the probe tightens to this cadence until the chain is healthy again.
	RelayHealthUnhealthyIntervalFlag = "relays-health-unhealthy-interval"
	SharedStateFlag                  = "shared-state"
	// SetRelayRetryLimitFlag controls the maximum number of retry attempts on relay errors
	// (both node errors and protocol errors) for consumers and smart routers.
	SetRelayRetryLimitFlag = "set-relay-retry-limit"
	// StatefulToBackupFlag widens the stateful broadcast to the backup tier. Off by default:
	// a stateful relay reaches every provider it selects, so turning this on sends every
	// stateful request to the backup as well — including the ones the primaries serve fine.
	StatefulToBackupFlag = "stateful-to-backup"
	// ReadYourWritesWindowFlag is how long an EVM write's sender and hash stay pinned to the
	// upstream that accepted it, so the pending-nonce read and the lookup that follow it see the
	// write (MAG-4032). 0 turns the pins off.
	ReadYourWritesWindowFlag    = "read-your-writes-window"
	DefaultReadYourWritesWindow = 30 * time.Second
	// RefusalEpisodeQuietWindowFlag is how long a provider has to go without refusing the router
	// before its refusal episode can end (rulebook Part I R-I, Settings: "Refusal episode quiet
	// window | 10 min"; MAG-6269).
	RefusalEpisodeQuietWindowFlag    = "refusal-episode-quiet-window"
	DefaultRefusalEpisodeQuietWindow = 10 * time.Minute
	// BatchNodeErrorOnAny controls batch request error detection for JSON-RPC batch requests
	BatchNodeErrorOnAnyFlag = "batch-node-error-on-any"

	// UseStaticSpecFlag allows loading specs from various sources instead of the blockchain.
	// This flag can be specified multiple times to aggregate specs from multiple sources.
	// Later sources override earlier ones for the same chain ID (last-wins).
	//
	// Supported formats:
	//   - Local file:      --use-static-spec ./specs/eth.json
	//   - Local directory: --use-static-spec ./specs/
	//   - GitHub URL:      --use-static-spec https://github.com/owner/repo/tree/branch/path/to/specs
	//   - GitHub URL:      --use-static-spec https://github.com/owner/repo (default branch, repo root)
	//   - GitHub tarball:  --use-static-spec https://codeload.github.com/owner/repo/tar.gz/refs/heads/main
	//   - GitLab URL:      --use-static-spec https://gitlab.com/owner/repo/-/tree/branch/path/to/specs
	//   - GitLab URL:      --use-static-spec https://gitlab.com/owner/repo (default branch, repo root)
	//   - GitLab tarball:  --use-static-spec https://gitlab.com/owner/repo/-/archive/main/repo-main.tar.gz
	//
	// A branch or tag name in a tree URL may hold slashes (tree/release/v1/path/to/specs).
	//
	// Public GitHub/GitLab repositories are fetched as a single tarball download
	// (not metered by the REST API rate limits), so no token is needed. The
	// listing-API flow remains as an automatic fallback.
	//
	// Multiple local files can be specified either as separate flags or comma-separated:
	//   --use-static-spec file1.json --use-static-spec file2.json
	//   --use-static-spec file1.json,file2.json
	//
	// Example with multiple sources (order matters - later overrides earlier):
	//   --use-static-spec https://github.com/magma-Devs/smart-router-specs/tree/main/specs \
	//   --use-static-spec https://gitlab.com/myorg/specs/-/tree/main \
	//   --use-static-spec ./local-overrides/
	//
	// For private GitHub/GitLab repositories, use the corresponding token flag.
	UseStaticSpecFlag = "use-static-spec"

	// BundledSpecDirFlag is a folder holding one lava-specs commit, with its SPEC_COMMIT (MAG-5601;
	// scripts/fetch-lava-specs.sh stages one). The router boots on it with no --use-static-spec, takes
	// every chain's error rows from it, and falls back to it when a source fails. A folder that is not
	// there is no bundle: the router then needs --use-static-spec. The released image has none.
	BundledSpecDirFlag = "bundled-spec-dir"
	// DefaultBundledSpecDir is where the router looks for a bundle: an image or a mount can put one there.
	DefaultBundledSpecDir = "/smart-router/specs"

	// SpecErrorRowsStageFlag is the switch (PRD per-chain error classification §7 Step 2; MAG-5609):
	// which replies a chain's spec rows decide. shadow (default): none, they are counted beside the
	// router's own rows; reads: reads; all: reads and writes, and each chain's write_rows. The rows
	// act only when every spec source the router loaded is pinned to one lava-specs commit (PRD §5.4,
	// staticspec.SpecCatalog.RowsMayAct): otherwise they are counted and never used.
	SpecErrorRowsStageFlag = "spec-error-rows-stage"

	// GitHubTokenFlag is a GitHub personal access token for accessing private repositories.
	// Public repositories need no token: specs are fetched via a codeload tarball
	// download, which is not metered by the REST API rate limit. The token only
	// matters for private repositories and for the contents-API fallback path.
	// Example: --github-token github_pat_xxxxxxxxxxxx
	GitHubTokenFlag = "github-token"

	// GitLabTokenFlag is a GitLab personal access token for accessing private repositories.
	// Supports both gitlab.com and self-hosted GitLab instances.
	// The token must have at least "Reporter" role with "read_repository" scope.
	// Required URL format: https://gitlab.com/{owner}/{repo}/-/tree/{branch}/{path}
	// Example: --gitlab-token glpat-xxxxxxxxxxxx
	GitLabTokenFlag = "gitlab-token"

	EpochDurationFlag       = "epoch-duration" // duration of each epoch for time-based epoch system (standalone mode)
	StandaloneEpochDuration = 15 * time.Minute // default epoch duration for standalone/static provider mode

	// ShutdownGracePeriodFlag controls how long graceful shutdown waits for in-flight
	// requests and WebSocket clients to finish before forcing exit. Default 25s leaves
	// a 5s margin under Kubernetes' default terminationGracePeriodSeconds of 30s.
	ShutdownGracePeriodFlag        = "shutdown-grace-period"
	DefaultShutdownGracePeriod     = 25 * time.Second
	EnableSelectionStatsHeaderFlag = "enable-selection-stats" // enable selection stats header for debugging provider selection // allows the user to manually load a spec providing a path, this is useful to test spec changes before they hit the blockchain

	// weighted selection flags (new system replacing tiers)
	ProviderOptimizerAvailabilityWeight = "qos-availability-weight"  // weight for availability score (default: 0.4)
	ProviderOptimizerLatencyWeight      = "qos-latency-weight"       // weight for latency score (default: 0.3)
	ProviderOptimizerSyncWeight         = "qos-sync-weight"          // weight for sync score (default: 0.2)
	ProviderOptimizerStakeWeight        = "qos-stake-weight"         // weight for stake (default: 0.1)
	ProviderOptimizerMinSelectionChance = "qos-min-selection-chance" // minimum selection probability for any provider (default: 0.01)
	ProviderOptimizerSelectionMode      = "qos-selection-mode"       // how the winner is picked from the scored providers: weighted-random (default) or best
	ProviderOptimizerSelectionPriority  = "qos-selection-priority"   // preset over the four weights above: balanced (default), most-reliable, fastest, freshest

	// optimizer qos sampling cadence — drives the in-memory /metrics
	// selection-score cache and the OTel optimizer_qos emit.
	OptimizerQosServerSamplingIntervalFlag = "optimizer-qos-sampling-interval" // interval to sample the qos reports
	// websocket flags
	RateLimitWebSocketFlag                       = "rate-limit-websocket-requests-per-connection"
	BanDurationForWebsocketRateLimitExceededFlag = "ban-duration-for-websocket-rate-limit-exceeded"
	LimitParallelWebsocketConnectionsPerIpFlag   = "limit-parallel-websocket-connections-per-ip"
	WebsocketTrustedProxiesFlag                  = "websocket-trusted-proxies"
	WebsocketUpstreamConnectionsPerURLFlag       = "websocket-upstream-connections-per-url"
	LimitWebsocketIdleTimeFlag                   = "limit-websocket-connection-idle-time"
	WebsocketKeepAliveIntervalFlag               = "websocket-keep-alive-interval"
	WebsocketWriteTimeoutFlag                    = "websocket-write-timeout"
	SkipWebsocketVerificationFlag                = "skip-websocket-verification"
	// SkipAllVerificationsFlag turns spec verification off process-wide. Broader than the
	// per-node-url "*" wildcard in skip-verifications: it covers EVERY provider this process
	// serves, healthy ones included. Prefer the wildcard for anything ongoing.
	SkipAllVerificationsFlag = "skip-all-verifications"
	// specification default flags
	ProbeUpdateWeightFlagName = "probe-update-weight"
	// ProbeLoopIntervalFlagName is the cadence of the MAG-2161 (Topic D) proactive health prober —
	// the telemetry-driven loop that owns direct-RPC endpoint health and probe-fed QoS.
	ProbeLoopIntervalFlagName = "probe-loop-interval"
	VerificationsIntervalFlag = "verifications-interval"
	VerificationsJitterFlag   = "verifications-jitter"
	// VerificationRetryDelayFlag is how long a provider failing a spec verification waits for
	// its first retry, and VerificationRetryMaxDelayFlag the longest it waits (MAG-3950).
	VerificationRetryDelayFlag    = "verification-retry-delay"
	VerificationRetryMaxDelayFlag = "verification-retry-max-delay"

	// batch request size limit
	MaxBatchRequestSizeFlag        = "max-batch-request-size"
	DefaultMaxBatchRequestSize int = 0 // 0 means unlimited

	// DisableBatchRequestRetryFlag prevents batch requests from being retried on consumer/smartrouter side
	DisableBatchRequestRetryFlag = "disable-batch-request-retry"

	// BenchAfterFlagName is FAILOVER-TASKS section 6's `bench-after`: how many consecutive failed
	// requests an endpoint may answer before it is taken out of rotation. Counts per endpoint
	// address, not per provider and not per customer request — one customer request that retries
	// across three endpoints writes one failure against each. A read whose reply is the node's own
	// error document (a JSON-RPC error object, a REST JSON body, a GraphQL errors list) counts once
	// another provider answers the same request, and not when none does (rpcsmartrouter's
	// readFaultHolder).
	BenchAfterFlagName               = "bench-after"
	MaxSessionsPerProviderFlagName   = "max-sessions-per-provider"  // Max number of sessions allowed per provider
	DefaultProcessingTimeoutFlagName = "default-processing-timeout" // default timeout for relay processing
	MinRelayTimeoutFlagName          = "min-relay-timeout"          // minimum relay timeout floor (default 1s)
	MaxCallerRelayTimeoutFlagName    = "max-caller-relay-timeout"   // how far a caller's router-relay-timeout may stretch a request's budget (default 0: not at all)
	CacheTimeoutFlagName             = "cache-timeout"              // per-relay cache lookup budget (default 50ms)
	// InflightMergeFlagName turns on the merge of identical reads that are in flight together: a
	// request no cache tier served waits for the request already out to a provider for the same
	// cache key, and is served its answer. Off by default.
	InflightMergeFlagName = "inflight-merge"
	// InflightMergeWaitFlagName is the longest such a request waits before it goes to a provider
	// itself. A request never waits longer than half its own attempt window.
	InflightMergeWaitFlagName = "inflight-merge-wait"
	// CacheMaxEntryBytesFlagName caps the reply body the router writes to its cache: a larger
	// reply is served but not written. Off by default (0): the cap applies only when the flag
	// carries a value.
	CacheMaxEntryBytesFlagName       = "cache-max-entry-bytes"
	DefaultCacheMaxEntryBytes  int64 = 0
	// AdditionalCacheMetricsFlagName turns on the record of what the cache decided for each
	// request: the series that say why a lookup was skipped, what a lookup found by kind of key,
	// which requests another spelling of the same call would share a key with, what was written
	// and why a reply was not, the bytes and lifetimes of the entries a RESP backend stores, and
	// relay_end's cache object. Off by default: it costs up to 112 series per (chain, interface,
	// method) a pod serves, 14 per (chain, interface) and up to 191 bytes on each relay_end line.
	AdditionalCacheMetricsFlagName = "additional-cache-metrics"
	// CacheLatestBlockShareFlagName is the share of the chain's average block time an answer
	// about the newest block is kept for, between 0 and 1. Off by default (0): such an answer
	// has the chain's short lifetime, an eighth of a block or the non-finalized floor.
	CacheLatestBlockShareFlagName = "cache-latest-block-share"

	// ResponseCompressionFlag controls the encoding used by the compression
	// middleware on client-facing responses. Accepted values: "gzip", "brotli", "off".
	// Default is "gzip" because brotli in Go (andybalholm/brotli) costs ~3x more CPU
	// than gzip for similar wire savings on typical JSON-RPC payloads.
	ResponseCompressionFlag    = "response-compression"
	ResponseCompressionGzip    = "gzip"
	ResponseCompressionBrotli  = "brotli"
	ResponseCompressionOff     = "off"
	DefaultResponseCompression = ResponseCompressionGzip
)

const (
	defaultRollingLogState        = "off"                 // off
	defaultRollingLogMaxSize      = "100"                 // 100MB
	defaultRollingLogMaxAge       = "1"                   // 1 day
	defaultRollingLogFileBackups  = "3"                   // 3 files of defaultRollingLogMaxSize size
	defaultRollingLogFileLocation = "logs/rollingRPC.log" // logs directory
	defaultRollingLogFormat       = "json"                // defaults to json format
)

// helper struct to propagate flags deeper into the code in an organized manner
type CmdFlags struct {
	HeadersFlag                       string        // comma separated list of headers, or * for all, default simple cors specification headers
	CredentialsFlag                   string        // access-control-allow-credentials, defaults to "true"
	OriginFlag                        string        // * for all (default), one origin, or a comma separated list; see CORSAllowOrigin
	MethodsFlag                       string        // whether to allow access control headers *, most proxies have their own access control so its not required
	ExposeHeadersFlag                 string        // Access-Control-Expose-Headers — response headers the browser is allowed to read (e.g. Router-Provider-Address). Empty = none.
	CDNCacheDuration                  string        // how long to cache the preflight response defaults 24 hours (in seconds) "86400"
	RelaysHealthEnableFlag            bool          // enables relay health check
	RelaysHealthIntervalFlag          time.Duration // interval for relay health check
	RelaysHealthUnhealthyIntervalFlag time.Duration // probe interval while a chain is unhealthy (recovery detection latency)
	DebugRelays                       bool          // enables debug mode for relays
	StaticSpecPaths                   []string      // paths to spec sources (files, directories, or remote URLs). Later entries override earlier for same chain ID.
	BundledSpecDir                    string        // the folder of bundled specs (MAG-5601); none there, as in the released image, means no bundle
	GitHubToken                       string        // GitHub personal access token for accessing private repositories
	GitLabToken                       string        // GitLab personal access token for accessing private repositories
	EpochDuration                     time.Duration // duration of each epoch for time-based epoch system (standalone mode)
	EnableSelectionStats              bool          // enables selection stats header for debugging provider selection
	DebugAddress                      string        // address for the debug HTTP server, e.g. ":9999". Empty = disabled.
	ResponseCompression               string        // "gzip" (default), "brotli", or "off" — controls client-facing response compression
	InflightMerge                     string        // which identical reads in flight together share one provider call: "off" or "pod"
	InflightMergeWait                 time.Duration // the longest a request waits for another request's answer before it goes to a provider itself
	ShutdownGracePeriod               time.Duration // graceful shutdown deadline; passed to chain listeners and upstream cleanup
	ReadYourWritesWindow              time.Duration // how long a write's sender and hash stay pinned to the upstream that accepted it; 0 = off
	RefusalEpisodeQuietWindow         time.Duration // how long a provider goes without refusing the router before its refusal episode can end; 0 or less = the 10m default
	CacheLatestBlockShare             float64       // share of a block an answer about the newest block is kept for; 0 = the chain's short lifetime
}

// default rolling logs behavior (if enabled) will store 3 files each 100MB for up to 1 day every time.
func AddRollingLogConfig(cmd *cobra.Command) {
	cmd.Flags().String(RollingLogLevelFlag, defaultRollingLogState, "rolling-log info level (off, debug, info, warn, error, fatal)")
	cmd.Flags().String(RollingLogMaxSizeFlag, defaultRollingLogMaxSize, "rolling-log max size in MB")
	cmd.Flags().String(RollingLogMaxAgeFlag, defaultRollingLogMaxAge, "max age in days")
	cmd.Flags().String(RollingLogBackupsFlag, defaultRollingLogFileBackups, "Keep up to X (number) old log files before purging")
	cmd.Flags().String(RollingLogFileLocationFlag, defaultRollingLogFileLocation, "where to store the rolling logs e.g /logs/provider1.log")
	cmd.Flags().String(RollingLogFormat, defaultRollingLogFormat, "rolling log format (json, text)")
}

func SetupRollingLogger() func() {
	return utils.RollingLoggerSetup(
		viper.GetString(RollingLogLevelFlag),
		viper.GetString(RollingLogFileLocationFlag),
		viper.GetString(RollingLogMaxSizeFlag),
		viper.GetString(RollingLogBackupsFlag),
		viper.GetString(RollingLogMaxAgeFlag),
		viper.GetString(RollingLogFormat),
	)
}

// ValidateDurationConfigValues rejects a duration config key written as a bare number.
//
// viper.GetDuration reads a bare number as nanoseconds, so
// `websocket-keep-alive-interval: 30` in a config file means 30ns rather than 30
// seconds: a ping ticker nine orders of magnitude too fast, and a write deadline that
// fails the first frame on every connection. The trap is the key registered beside
// them — LimitWebsocketIdleTimeFlag IS a plain seconds count — so an operator being
// consistent across the block gets it wrong, silently.
//
// The test is exact rather than a threshold, so there is no number to justify: a flag
// default, an explicit --flag and a unit-suffixed config value all reach viper as
// strings, and only a bare config number arrives as a number. The shape of the value
// answers the question.
//
// Applied to the keys the caller names rather than every duration flag in the command:
// a config that already carries a bare number for some older key is running with the
// value it has today, and failing its next startup is a larger change than this is.
func ValidateDurationConfigValues(v *viper.Viper, flagNames ...string) error {
	for _, flagName := range flagNames {
		switch raw := v.Get(flagName).(type) {
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
			return utils.FormatError("duration config value has no unit, and a bare number is read as nanoseconds", nil,
				utils.LogAttr("flag", flagName),
				utils.LogAttr("value", raw),
				utils.LogAttr("write_it_as", "a duration with a unit, e.g. 30s, 500ms or 2m"),
			)
		}
	}
	return nil
}

// ValidateEpochDuration refuses a negative --epoch-duration. Zero is fine: it means unset,
// and the caller substitutes StandaloneEpochDuration. A negative value is never one a
// router runs on today: CalculateCurrentEpoch divides by it into a uint64, which wraps to a
// huge epoch number, and the next boundary lands in the past, so the epoch timer fires
// again as soon as it is set.
func ValidateEpochDuration(epochDuration time.Duration) error {
	if epochDuration < 0 {
		return utils.FormatError("--"+EpochDurationFlag+" must not be negative", nil,
			utils.LogAttr("value", epochDuration),
			utils.LogAttr("write_it_as", "a positive duration such as 30m, or leave it unset for the 15m default"),
		)
	}
	return nil
}
