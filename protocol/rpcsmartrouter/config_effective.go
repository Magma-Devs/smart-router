package rpcsmartrouter

import (
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/staticspec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/version"
	zerolog "github.com/rs/zerolog"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

// The config_effective event: what this process runs with, written once at startup.
// docs/CONFIG-EFFECTIVE-EVENT.md is its contract.
const (
	configEffectiveEvent  = "config_effective"
	configEffectiveSchema = 1
)

// flagVisibility says whether config_effective writes a flag's value.
type flagVisibility int

const (
	// flagWritten: the value is written under flags.
	flagWritten flagVisibility = iota + 1
	// flagWithheld: only whether the flag holds a value is written, under withheld. For a credential,
	// or an address or url that can carry one.
	flagWithheld
)

// configFlagVisibility classifies every flag of the rpcsmartrouter command. A flag missing here is
// written nowhere, and TestConfigEffective_EveryFlagIsClassified fails until it is classified.
var configFlagVisibility = map[string]flagVisibility{
	"additional-cache-metrics":                       flagWritten,
	"allow-insecure-provider-dialing":                flagWritten,
	"ban-duration-for-websocket-rate-limit-exceeded": flagWritten,
	"batch-node-error-on-any":                        flagWritten,
	"bench-after":                                    flagWritten,
	"bundled-spec-dir":                               flagWritten,
	"cache-be":                                       flagWithheld,
	"cache-be-key-prefix":                            flagWritten,
	"cache-latest-block-share":                       flagWritten,
	"cache-max-entry-bytes":                          flagWritten,
	"cache-timeout":                                  flagWritten,
	"cdn-cache-duration":                             flagWritten,
	"chain-tracker-gate-full-interval":               flagWritten,
	"chain-tracker-idle-after":                       flagWritten,
	"chain-tracker-idle-poll-interval":               flagWritten,
	"chain-tracker-park-backups-after":               flagWritten,
	"chain-tracker-park-poll-interval":               flagWritten,
	"chain-tracker-poll-divisor":                     flagWritten,
	"consistency-block-gap-factor":                   flagWritten,
	"cors-credentials":                               flagWritten,
	"cors-expose-headers":                            flagWritten,
	"cors-headers":                                   flagWritten,
	"cors-methods":                                   flagWritten,
	"cors-origin":                                    flagWritten,
	"debug-address":                                  flagWritten,
	"debug-probes":                                   flagWritten,
	"debug-relays":                                   flagWritten,
	"default-processing-timeout":                     flagWritten,
	"disable-batch-request-retry":                    flagWritten,
	"enable-fork-detection":                          flagWritten,
	"enable-selection-stats":                         flagWritten,
	"epoch-duration":                                 flagWritten,
	"github-token":                                   flagWithheld,
	"gitlab-token":                                   flagWithheld,
	"inflight-merge":                                 flagWritten,
	"inflight-merge-wait":                            flagWritten,
	"limit-parallel-websocket-connections-per-ip":    flagWritten,
	"limit-websocket-connection-idle-time":           flagWritten,
	"log-format":                                     flagWritten,
	"log-level":                                      flagWritten,
	"max-batch-request-size":                         flagWritten,
	"max-caller-relay-timeout":                       flagWritten,
	"max-sessions-per-provider":                      flagWritten,
	"maximum-streams-per-connection":                 flagWritten,
	"metrics-listen-address":                         flagWritten,
	"min-relay-timeout":                              flagWritten,
	"optimizer-qos-sampling-interval":                flagWritten,
	"otel-trace-body":                                flagWritten,
	"pprof-address":                                  flagWritten,
	"probe-loop-interval":                            flagWritten,
	"probe-update-weight":                            flagWritten,
	"pyroscope-address":                              flagWithheld,
	"pyroscope-app-name":                             flagWritten,
	"pyroscope-block-profile-rate":                   flagWritten,
	"pyroscope-mutex-profile-fraction":               flagWritten,
	"pyroscope-tags":                                 flagWithheld,
	"qos-availability-weight":                        flagWritten,
	"qos-latency-weight":                             flagWritten,
	"qos-min-selection-chance":                       flagWritten,
	"qos-selection-mode":                             flagWritten,
	"qos-selection-priority":                         flagWritten,
	"qos-stake-weight":                               flagWritten,
	"qos-sync-weight":                                flagWritten,
	"rate-limit-websocket-requests-per-connection":   flagWritten,
	"read-your-writes-window":                        flagWritten,
	"refusal-episode-quiet-window":                   flagWritten,
	"relays-health-enable":                           flagWritten,
	"relays-health-interval":                         flagWritten,
	"relays-health-unhealthy-interval":               flagWritten,
	"resp-cache-addresses":                           flagWithheld,
	"resp-cache-key-prefix":                          flagWritten,
	"resp-cache-topology":                            flagWritten,
	"response-compression":                           flagWritten,
	"rolling-log-backups":                            flagWritten,
	"rolling-log-file-location":                      flagWritten,
	"rolling-log-format":                             flagWritten,
	"rolling-log-level":                              flagWritten,
	"rolling-log-max-age":                            flagWritten,
	"rolling-log-max-size":                           flagWritten,
	"secondary-cache-be":                             flagWithheld,
	"secondary-cache-mode":                           flagWritten,
	"secondary-cache-timeout":                        flagWritten,
	"secondary-resp-cache-addresses":                 flagWithheld,
	"secondary-resp-cache-key-prefix":                flagWritten,
	"secondary-resp-cache-topology":                  flagWritten,
	"set-relay-retry-limit":                          flagWritten,
	"shared-state":                                   flagWritten,
	"shutdown-grace-period":                          flagWritten,
	"skip-all-verifications":                         flagWritten,
	"skip-websocket-verification":                    flagWritten,
	"spec-error-rows-stage":                          flagWritten,
	"stateful-to-backup":                             flagWritten,
	"strategy":                                       flagWritten,
	"test-mode":                                      flagWritten,
	"usage-otel-batch-size":                          flagWritten,
	"usage-otel-enabled":                             flagWritten,
	"usage-otel-endpoint":                            flagWithheld,
	"usage-otel-export-timeout":                      flagWritten,
	"usage-otel-flush-interval":                      flagWritten,
	"usage-otel-insecure":                            flagWritten,
	"usage-otel-queue-size":                          flagWritten,
	"usage-otel-service-instance-id":                 flagWritten,
	"usage-otel-service-name":                        flagWritten,
	"use-static-spec":                                flagWithheld,
	"verification-retry-delay":                       flagWritten,
	"verification-retry-max-delay":                   flagWritten,
	"verifications-interval":                         flagWritten,
	"verifications-jitter":                           flagWritten,
	"websocket-keep-alive-interval":                  flagWritten,
	"websocket-trusted-proxies":                      flagWritten,
	"websocket-upstream-connections-per-url":         flagWritten,
	"websocket-write-timeout":                        flagWritten,
}

// configFlagsFromCommandLine are the written flags the router reads from the command line alone,
// through the variable the flag is bound to or cmd.Flags(): a config-file value for one of them is
// not used, so the event reads it from the flag too. The router reads every other written flag
// through viper, the command line over the config file over the default, and so does the event.
var configFlagsFromCommandLine = map[string]bool{
	"ban-duration-for-websocket-rate-limit-exceeded": true,
	"batch-node-error-on-any":                        true,
	"cache-timeout":                                  true,
	"default-processing-timeout":                     true,
	"disable-batch-request-retry":                    true,
	"limit-parallel-websocket-connections-per-ip":    true,
	"log-level":                                    true,
	"max-batch-request-size":                       true,
	"max-caller-relay-timeout":                     true,
	"max-sessions-per-provider":                    true,
	"maximum-streams-per-connection":               true,
	"min-relay-timeout":                            true,
	"optimizer-qos-sampling-interval":              true,
	"pprof-address":                                true,
	"probe-loop-interval":                          true,
	"pyroscope-app-name":                           true,
	"pyroscope-block-profile-rate":                 true,
	"pyroscope-mutex-profile-fraction":             true,
	"rate-limit-websocket-requests-per-connection": true,
	"set-relay-retry-limit":                        true,
	"skip-all-verifications":                       true,
	"skip-websocket-verification":                  true,
	"strategy":                                     true,
	"test-mode":                                    true,
	"verification-retry-delay":                     true,
	"verification-retry-max-delay":                 true,
	"verifications-interval":                       true,
	"verifications-jitter":                         true,
}

// configEffective is the event's body. Every field is built from allowlisted values: no url, path,
// query, header or key of an upstream or a backend reaches it.
type configEffective struct {
	version    string
	commit     string
	configFile string
	flags      []configFlag
	withheld   []configFlag
	providers  []configProvider
}

type configFlag struct {
	name  string
	kind  string // the pflag type name
	value any    // flags: the effective value; withheld: whether the flag holds a value
}

type configProvider struct {
	id           string
	tier         string
	chain        string
	apiInterface string
	group        string
	urls         []configURL
}

type configURL struct {
	fingerprint       string
	scheme            string
	addons            []string
	standaloneAddons  bool
	skipVerifications []string
	methods           []string
	acceptEncoding    string
	timeoutMs         int64
	derived           []configDerivedURL
}

// configDerivedURL is a url the router dials that it derives from a configured url: the configured
// url with an internal path of the chain's spec appended (expandInternalPaths).
type configDerivedURL struct {
	fingerprint string
	// internalPath is the spec's path appended, "" when it holds a value of the configured url
	// (publishedInternalPath).
	internalPath string
}

// nodeURLDeriver lists the urls the router dials for one configured node url of a provider: the url
// itself, the urls derived from it, or both (dialedNodeUrls).
type nodeURLDeriver func(provider *routersession.RPCStaticProviderEndpoint, nodeURL common.NodeUrl) []common.NodeUrl

// The tiers a provider is configured in.
const (
	configTierPrimary = "primary"
	configTierBackup  = "backup"
)

// newConfigEffective reads every flag of flags from where the router reads it (v, or the flag itself
// for configFlagsFromCommandLine) and describes each provider of primary and backup, with the urls
// derive derives from each of its urls. A nil derive derives none.
func newConfigEffective(flags *pflag.FlagSet, v *viper.Viper, primary, backup []*routersession.RPCStaticProviderEndpoint, derive nodeURLDeriver) *configEffective {
	event := &configEffective{
		version:    version.Version,
		commit:     version.Commit,
		configFile: v.ConfigFileUsed(),
	}
	flags.VisitAll(func(flag *pflag.Flag) {
		switch configFlagVisibility[flag.Name] {
		case flagWritten:
			value := effectiveFlagValue(v, flag)
			if configFlagsFromCommandLine[flag.Name] {
				value = commandLineFlagValue(flags, flag)
			}
			event.flags = append(event.flags, configFlag{name: flag.Name, kind: flag.Value.Type(), value: value})
		case flagWithheld:
			event.withheld = append(event.withheld, configFlag{name: flag.Name, value: flagHoldsValue(v, flag)})
		}
	})
	sort.Slice(event.flags, func(i, j int) bool { return event.flags[i].name < event.flags[j].name })
	sort.Slice(event.withheld, func(i, j int) bool { return event.withheld[i].name < event.withheld[j].name })
	event.providers = append(configProviders(primary, configTierPrimary, derive), configProviders(backup, configTierBackup, derive)...)
	return event
}

// effectiveFlagValue is the flag's value as the router reads it, typed by the flag's own type.
func effectiveFlagValue(v *viper.Viper, flag *pflag.Flag) any {
	switch flag.Value.Type() {
	case "bool":
		return v.GetBool(flag.Name)
	case "int", "int8", "int16", "int32", "int64":
		return v.GetInt64(flag.Name)
	case "uint", "uint8", "uint16", "uint32", "uint64":
		return v.GetUint64(flag.Name)
	case "float32", "float64":
		return v.GetFloat64(flag.Name)
	case "duration":
		return v.GetDuration(flag.Name).String()
	case "stringSlice", "stringArray":
		return v.GetStringSlice(flag.Name)
	default:
		return v.GetString(flag.Name)
	}
}

// commandLineFlagValue is the value the flag holds: the command line's, or its default. For a flag
// bound to a variable, the variable's value. Typed like effectiveFlagValue.
func commandLineFlagValue(flags *pflag.FlagSet, flag *pflag.Flag) any {
	text := flag.Value.String()
	switch flag.Value.Type() {
	case "bool":
		if value, err := strconv.ParseBool(text); err == nil {
			return value
		}
	case "int", "int8", "int16", "int32", "int64":
		if value, err := strconv.ParseInt(text, 10, 64); err == nil {
			return value
		}
	case "uint", "uint8", "uint16", "uint32", "uint64":
		if value, err := strconv.ParseUint(text, 10, 64); err == nil {
			return value
		}
	case "float32", "float64":
		if value, err := strconv.ParseFloat(text, 64); err == nil {
			return value
		}
	case "stringSlice":
		if value, err := flags.GetStringSlice(flag.Name); err == nil {
			return value
		}
	case "stringArray":
		if value, err := flags.GetStringArray(flag.Name); err == nil {
			return value
		}
	}
	return text
}

// flagHoldsValue reports whether a withheld flag is set to anything at all.
func flagHoldsValue(v *viper.Viper, flag *pflag.Flag) bool {
	switch flag.Value.Type() {
	case "stringSlice", "stringArray":
		return len(v.GetStringSlice(flag.Name)) > 0
	default:
		return strings.TrimSpace(v.GetString(flag.Name)) != ""
	}
}

func configProviders(endpoints []*routersession.RPCStaticProviderEndpoint, tier string, derive nodeURLDeriver) []configProvider {
	providers := make([]configProvider, 0, len(endpoints))
	for _, endpoint := range endpoints {
		if endpoint == nil {
			continue
		}
		provider := configProvider{
			id:           endpoint.Name,
			tier:         tier,
			chain:        endpoint.ChainID,
			apiInterface: endpoint.ApiInterface,
			group:        endpoint.GroupLabel,
		}
		for _, nodeURL := range endpoint.NodeUrls {
			provider.urls = append(provider.urls, configURL{
				fingerprint:       metrics.URLFingerprint(nodeURL.Url),
				scheme:            urlScheme(nodeURL.Url),
				addons:            nodeURL.Addons,
				standaloneAddons:  nodeURL.StandaloneAddons,
				skipVerifications: nodeURL.SkipVerifications,
				methods:           nodeURL.Methods,
				acceptEncoding:    nodeURL.UpstreamAcceptEncoding(),
				timeoutMs:         nodeURL.Timeout.Milliseconds(),
				derived:           derivedURLs(endpoint, nodeURL, derive),
			})
		}
		providers = append(providers, provider)
	}
	return providers
}

// derivedURLs are the urls the router derives from nodeURL, each once, by fingerprint and internal
// path. The configured url itself is not one, also where it already ends in the path.
func derivedURLs(provider *routersession.RPCStaticProviderEndpoint, nodeURL common.NodeUrl, derive nodeURLDeriver) []configDerivedURL {
	derived := []configDerivedURL{}
	if derive == nil {
		return derived
	}
	seen := map[string]bool{}
	for _, dialed := range derive(provider, nodeURL) {
		if dialed.Url == nodeURL.Url || seen[dialed.Url] {
			continue
		}
		seen[dialed.Url] = true
		derived = append(derived, configDerivedURL{
			fingerprint:  metrics.URLFingerprint(dialed.Url),
			internalPath: publishedInternalPath(dialed.InternalPath, nodeURL),
		})
	}
	return derived
}

// publishedInternalPath is internalPath, which the spec names, or "" when it holds a value of
// nodeURL that may be a key: a credential of its auth configuration, or a path segment, query value
// or userinfo of the url that the redactor counts as a secret (common.NodeUrl.SecretValues).
func publishedInternalPath(internalPath string, nodeURL common.NodeUrl) string {
	credentials, candidates := nodeURL.SecretValues()
	for _, value := range credentials {
		if value != "" && strings.Contains(internalPath, value) {
			return ""
		}
	}
	for _, value := range candidates {
		if utils.LooksLikeSecret(value) && strings.Contains(internalPath, value) {
			return ""
		}
	}
	return internalPath
}

// catalogNodeURLDeriver derives node urls as the router's endpoints will, from the internal paths of
// each chain's spec in catalog (dialedNodeUrls). It reads a chain's spec once and registers nothing:
// the chain's endpoint loads it again when it boots. A chain whose spec does not expand derives no
// url; its endpoint then fails to boot. A nil catalog derives none.
func catalogNodeURLDeriver(catalog *staticspec.SpecCatalog) nodeURLDeriver {
	if catalog == nil {
		return nil
	}
	parsers := map[string]chainlib.ChainParser{}
	return func(provider *routersession.RPCStaticProviderEndpoint, nodeURL common.NodeUrl) []common.NodeUrl {
		key := provider.ChainID + "/" + provider.ApiInterface
		parser, read := parsers[key]
		if !read {
			if fresh, err := chainlib.NewChainParser(provider.ApiInterface); err == nil {
				if spec, err := staticspec.ExpandedSpec(catalog, provider.ChainID); err == nil && spec != nil {
					fresh.SetSpec(*spec)
					parser = fresh
				}
			}
			parsers[key] = parser
		}
		if parser == nil {
			return nil
		}
		return dialedNodeUrls([]common.NodeUrl{nodeURL}, parser, provider.ApiInterface)
	}
}

// urlScheme is the scheme of a node url, lower-cased, and only when it is one the router dials: the
// one part of a url written. Anything else, a url that does not parse included, is "".
func urlScheme(rawURL string) string {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return ""
	}
	switch scheme := strings.ToLower(parsed.Scheme); scheme {
	case "http", "https", "ws", "wss", "grpc", "grpcs", "tcp":
		return scheme
	default:
		return ""
	}
}

func (e *configEffective) MarshalZerologObject(event *zerolog.Event) {
	event.Str("event", configEffectiveEvent).
		Int("schema", configEffectiveSchema).
		Str("version", e.version).
		Str("commit", e.commit).
		Str("config_file", e.configFile)
	flags := zerolog.Dict()
	for _, flag := range e.flags {
		switch value := flag.value.(type) {
		case bool:
			flags.Bool(flag.name, value)
		case int64:
			flags.Int64(flag.name, value)
		case uint64:
			flags.Uint64(flag.name, value)
		case float64:
			flags.Float64(flag.name, value)
		case []string:
			flags.Strs(flag.name, nonNil(value))
		case string:
			flags.Str(flag.name, value)
		}
	}
	event.Dict("flags", flags)
	withheld := zerolog.Dict()
	for _, flag := range e.withheld {
		holds, _ := flag.value.(bool)
		withheld.Bool(flag.name, holds)
	}
	event.Dict("withheld", withheld)
	event.Array("providers", configProviderList(e.providers))
}

type configProviderList []configProvider

func (providers configProviderList) MarshalZerologArray(array *zerolog.Array) {
	for i := range providers {
		array.Object(&providers[i])
	}
}

func (p *configProvider) MarshalZerologObject(event *zerolog.Event) {
	event.Str("id", p.id).
		Str("tier", p.tier).
		Str("chain", p.chain).
		Str("api_interface", p.apiInterface).
		Str("group", p.group).
		Array("urls", configURLList(p.urls))
}

type configURLList []configURL

func (urls configURLList) MarshalZerologArray(array *zerolog.Array) {
	for i := range urls {
		array.Object(&urls[i])
	}
}

func (u *configURL) MarshalZerologObject(event *zerolog.Event) {
	event.Str("fingerprint", u.fingerprint).
		Str("scheme", u.scheme).
		Strs("addons", nonNil(u.addons)).
		Bool("standalone_addons", u.standaloneAddons).
		Strs("skip_verifications", nonNil(u.skipVerifications)).
		Strs("methods", nonNil(u.methods)).
		Str("accept_encoding", u.acceptEncoding).
		Int64("timeout_ms", u.timeoutMs).
		Array("derived", configDerivedURLList(u.derived))
}

type configDerivedURLList []configDerivedURL

func (urls configDerivedURLList) MarshalZerologArray(array *zerolog.Array) {
	for i := range urls {
		array.Object(&urls[i])
	}
}

func (u *configDerivedURL) MarshalZerologObject(event *zerolog.Event) {
	event.Str("fingerprint", u.fingerprint).
		Str("internal_path", u.internalPath)
}

// writeConfigEffective writes the event, at INFO on every enabled sink whatever --log-level says,
// with the urls derived from the specs in catalog (nil: none).
func writeConfigEffective(flags *pflag.FlagSet, v *viper.Viper, primary, backup []*routersession.RPCStaticProviderEndpoint, catalog *staticspec.SpecCatalog) {
	utils.LogEvent(configEffectiveEvent, newConfigEffective(flags, v, primary, backup, catalogNodeURLDeriver(catalog)))
}
