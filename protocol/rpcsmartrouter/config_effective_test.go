package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/staticspec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/version"
	zerolog "github.com/rs/zerolog"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
)

// The golden files in testdata/config_effective are the event as docs/CONFIG-EFFECTIVE-EVENT.md
// describes it. Regenerate with: go test ./protocol/rpcsmartrouter/ -run ConfigEffective -update-config-effective
var updateConfigEffectiveGolden = flag.Bool("update-config-effective", false, "rewrite testdata/config_effective from the built events")

// Values that may reach a router's configuration and must never reach the event.
const (
	secretToken     = "ghp_SECRETtoken0123456789"
	secretPassword  = "s3cr3t-cache-password"
	secretPathKey   = "pathKEY0123456789abcdef"
	secretQueryKey  = "queryKEY0123456789abcdef"
	secretUserinfo  = "userinfoPASS"
	secretHeaderVal = "headerVALUE0123456789"
	secretAuthQuery = "authQUERY0123456789"
	secretHostLabel = "private-node-7f3a9c"
	secretOTLPHost  = "collector.internal.example"
)

// TestConfigEffective_EveryFlagIsClassified fails when a flag is added to the command without a
// line in configFlagVisibility, and when a line names a flag the command does not define.
func TestConfigEffective_EveryFlagIsClassified(t *testing.T) {
	cmd := CreateRPCSmartRouterCobraCommand()
	defined := map[string]bool{}
	var unclassified []string
	cmd.Flags().VisitAll(func(f *pflag.Flag) {
		defined[f.Name] = true
		if configFlagVisibility[f.Name] == 0 {
			unclassified = append(unclassified, f.Name)
		}
	})
	require.Empty(t, unclassified, "classify each new flag in configFlagVisibility (config_effective.go): flagWritten writes its value, flagWithheld only whether it is set")
	var stale []string
	for name := range configFlagVisibility {
		if !defined[name] {
			stale = append(stale, name)
		}
	}
	sort.Strings(stale)
	require.Empty(t, stale, "configFlagVisibility names flags the command does not define")
}

// configEffectiveCase builds the event from a command line, a config file and providers, as RunE does.
func configEffectiveCase(t *testing.T, args []string, configYAML string, primary, backup []*routersession.RPCStaticProviderEndpoint, derive nodeURLDeriver) string {
	t.Helper()
	prevVersion, prevCommit := version.Version, version.Commit
	version.Version, version.Commit = "v0.0.0-test", "0000000000000000000000000000000000000000"
	t.Cleanup(func() { version.Version, version.Commit = prevVersion, prevCommit })

	cmd := CreateRPCSmartRouterCobraCommand()
	require.NoError(t, cmd.Flags().Parse(args))
	// A flag bound to a package variable (--strategy) keeps a parsed value for the next command this
	// process builds, so each case puts back what it set.
	t.Cleanup(func() {
		cmd.Flags().Visit(func(f *pflag.Flag) {
			if _, isList := f.Value.(pflag.SliceValue); !isList {
				_ = f.Value.Set(f.DefValue)
			}
		})
	})
	v := viper.New()
	require.NoError(t, v.BindPFlags(cmd.Flags()))
	if configYAML != "" {
		v.SetConfigType("yaml")
		require.NoError(t, v.ReadConfig(strings.NewReader(configYAML)))
	}
	var out bytes.Buffer
	logger := zerolog.New(&out)
	logger.Info().EmbedObject(newConfigEffective(cmd.Flags(), v, primary, backup, derive)).Msg(configEffectiveEvent)
	return strings.TrimSpace(out.String())
}

func providerFixture(name, chain, apiInterface string, urls ...common.NodeUrl) *routersession.RPCStaticProviderEndpoint {
	return &routersession.RPCStaticProviderEndpoint{Name: name, ChainID: chain, ApiInterface: apiInterface, NodeUrls: urls}
}

func requireConfigEffectiveGolden(t *testing.T, name, line string) {
	t.Helper()
	var pretty bytes.Buffer
	require.NoError(t, json.Indent(&pretty, []byte(line), "", "  "))
	pretty.WriteByte('\n')
	path := filepath.Join("testdata", "config_effective", name+".json")
	if *updateConfigEffectiveGolden {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, pretty.Bytes(), 0o600))
	}
	want, err := os.ReadFile(path)
	require.NoError(t, err, "golden file missing: run with -update-config-effective")
	require.Equal(t, string(want), pretty.String(), "config_effective differs from %s", path)
}

func TestConfigEffective_Golden(t *testing.T) {
	primary := []*routersession.RPCStaticProviderEndpoint{
		providerFixture("node-a", "ETH1", "jsonrpc",
			common.NodeUrl{
				Url:        "https://" + secretUserinfo + "@eth.example.com/v2/" + secretPathKey + "?apikey=" + secretQueryKey,
				AuthConfig: common.AuthConfig{AuthHeaders: map[string]string{"x-api-key": secretHeaderVal}, AuthQuery: "key=" + secretAuthQuery},
				Addons:     []string{"archive", "debug"},
				Timeout:    10 * time.Second,
			},
			common.NodeUrl{Url: "wss://" + secretHostLabel + ".example.com/ws/" + secretPathKey},
		),
		providerFixture("node-b", "ETH1", "jsonrpc", common.NodeUrl{Url: "https://eth-b.example.com", AcceptEncoding: "gzip", Methods: []string{"eth_call"}}),
	}
	primary[1].GroupLabel = "tier-1"
	backup := []*routersession.RPCStaticProviderEndpoint{
		providerFixture("node-c", "ETH1", "jsonrpc", common.NodeUrl{Url: "https://eth-c.example.com/" + secretPathKey, SkipVerifications: []string{"chain-id"}}),
	}

	cases := []struct {
		name       string
		args       []string
		configYAML string
	}{
		{"defaults", nil, ""},
		{"flags_config_and_secrets", []string{
			"--log-level", "warn",
			"--github-token", secretToken,
			"--resp-cache-addresses", "redis://user:" + secretPassword + "@cache.example.com:6379",
			"--usage-otel-endpoint", "https://" + secretOTLPHost + ":4318",
			"--use-static-spec", "https://github.com/example/specs/tree/" + secretPathKey,
			"--strategy", "latency",
		}, "set-relay-retry-limit: 5\nshared-state: true\ncache-be: \"cache.example.com:7778\"\n"},
	}
	for tcIndex, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			line := configEffectiveCase(t, tc.args, tc.configYAML, primary, backup, nil)
			requireConfigEffectiveGolden(t, tc.name, line)
			for _, secret := range []string{secretToken, secretPassword, secretPathKey, secretQueryKey, secretUserinfo, secretHeaderVal, secretAuthQuery, secretHostLabel, secretOTLPHost, "x-api-key", "example.com"} {
				require.NotContains(t, line, secret, "tc #%d", tcIndex)
			}
		})
	}
}

// TestConfigEffective_FlagValueIsTheOneTheRouterReads: a flag the router reads through viper takes
// the command line over the config file over the default; a flag it reads from the command line
// alone ignores the config file. Each is typed by the flag's own type.
func TestConfigEffective_FlagValueIsTheOneTheRouterReads(t *testing.T) {
	line := configEffectiveCase(t, []string{"--bench-after", "7"},
		"bench-after: 5\nshared-state: true\nset-relay-retry-limit: 5\nlog-level: error\n", nil, nil, nil)
	var event struct {
		Flags    map[string]any  `json:"flags"`
		Withheld map[string]bool `json:"withheld"`
	}
	require.NoError(t, json.Unmarshal([]byte(line), &event))
	require.Equal(t, float64(7), event.Flags["bench-after"], "viper: the command line wins over the config file")
	require.Equal(t, true, event.Flags["shared-state"], "viper: the config file wins over the default")
	require.Equal(t, float64(3), event.Flags["set-relay-retry-limit"], "command line only: the config file is not read")
	require.Equal(t, "info", event.Flags["log-level"], "command line only: the config file is not read")
	require.Equal(t, "30s", event.Flags["default-processing-timeout"], "the default")
	require.Equal(t, false, event.Withheld["github-token"], "a withheld flag says whether it is set")
	for name, visibility := range configFlagVisibility {
		switch visibility {
		case flagWritten:
			require.Contains(t, event.Flags, name)
			require.NotContains(t, event.Withheld, name)
		case flagWithheld:
			require.Contains(t, event.Withheld, name)
			require.NotContains(t, event.Flags, name)
			require.False(t, configFlagsFromCommandLine[name], "%s: a withheld flag has no value to read", name)
		}
	}
	for name := range configFlagsFromCommandLine {
		require.Equal(t, flagWritten, configFlagVisibility[name], "%s is a written flag", name)
	}
}

// A router runs at warn unless a deployment says otherwise; the event is written at either level.
func TestConfigEffective_WrittenAtEveryLevel(t *testing.T) {
	for _, level := range []zerolog.Level{zerolog.InfoLevel, zerolog.WarnLevel, zerolog.ErrorLevel} {
		t.Run(level.String(), func(t *testing.T) {
			var out bytes.Buffer
			restore := utils.SetStdLogger(zerolog.New(&out).Level(level))
			defer restore()
			cmd := CreateRPCSmartRouterCobraCommand()
			v := viper.New()
			require.NoError(t, v.BindPFlags(cmd.Flags()))
			writeConfigEffective(cmd.Flags(), v, nil, nil, nil)

			var lines int
			for _, raw := range strings.Split(strings.TrimSpace(out.String()), "\n") {
				var line map[string]any
				require.NoError(t, json.Unmarshal([]byte(raw), &line), raw)
				require.Equal(t, configEffectiveEvent, line["event"])
				require.Equal(t, "info", line["level"])
				require.Equal(t, configEffectiveEvent, line["message"])
				lines++
			}
			require.Equal(t, 1, lines)
		})
	}
}

// A configured url of a chain whose spec has internal paths lists, under derived, each url the
// router derives from it by its fingerprint, the url label of its per-url series, and the spec's
// path. Nothing of the configured url reaches the event.
func TestConfigEffective_DerivedURLs(t *testing.T) {
	bundle := t.TempDir()
	for source, name := range map[string]string{"../../specs/ethereum.json": "ethereum.json", "testdata/specs/avalanche.json": "avalanche.json"} {
		raw, err := os.ReadFile(source)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(bundle, name), raw, 0o600))
	}
	catalog, err := staticspec.LoadSpecCatalog(context.Background(), bundle, nil, "", "")
	require.NoError(t, err)

	base := "https://" + secretHostLabel + ".example.com/ext/bc/" + secretPathKey + "?apikey=" + secretQueryKey
	pinned := "https://avax-pinned.example.com/ext/bc/C/rpc"
	primary := []*routersession.RPCStaticProviderEndpoint{
		providerFixture("node-a", "AVAX", "jsonrpc",
			common.NodeUrl{Url: base, AuthConfig: common.AuthConfig{AuthHeaders: map[string]string{"x-api-key": secretHeaderVal}}},
			common.NodeUrl{Url: pinned, InternalPath: "/C/rpc"},
		),
		providerFixture("node-b", "ETH1", "jsonrpc", common.NodeUrl{Url: "https://eth-b.example.com"}),
	}
	line := configEffectiveCase(t, nil, "", primary, nil, catalogNodeURLDeriver(catalog))
	for _, secret := range []string{secretPathKey, secretQueryKey, secretHeaderVal, secretHostLabel, "x-api-key", "example.com"} {
		require.NotContains(t, line, secret)
	}

	var event struct {
		Providers []struct {
			ID   string `json:"id"`
			URLs []struct {
				Fingerprint string `json:"fingerprint"`
				Derived     []struct {
					Fingerprint  string `json:"fingerprint"`
					InternalPath string `json:"internal_path"`
				} `json:"derived"`
			} `json:"urls"`
		} `json:"providers"`
	}
	require.NoError(t, json.Unmarshal([]byte(line), &event))
	require.Len(t, event.Providers, 2)
	avax := event.Providers[0].URLs
	require.Len(t, avax, 2)
	got := map[string]string{}
	for _, derived := range avax[0].Derived {
		got[derived.InternalPath] = derived.Fingerprint
	}
	want := map[string]string{}
	for _, path := range []string{"/C/avax", "/P", "/X"} {
		// The path goes under the url's own path and its query stays after it (MAG-5259); appended
		// as text it went inside the query.
		derived := "https://" + secretHostLabel + ".example.com/ext/bc/" + secretPathKey + path + "?apikey=" + secretQueryKey
		want[path] = metrics.URLFingerprint(derived)
	}
	require.Equal(t, want, got, "the urls the router dials for the base url, each by the url label of its series")
	require.Empty(t, avax[1].Derived, "a url pinned to an internal path is dialed as configured")
	require.Empty(t, event.Providers[1].URLs[0].Derived, "a chain without internal paths derives nothing")
}

// An internal path that holds a value of the configured url that may be a key is not written: the
// derived url is named by its fingerprint alone.
func TestConfigEffective_DerivedPathHoldingAConfiguredValueIsWithheld(t *testing.T) {
	key := "abcdef0123456789abcdef"
	nodeURL := common.NodeUrl{Url: "https://node.example.com/" + key, AuthConfig: common.AuthConfig{AuthHeaders: map[string]string{"x-api-key": "C"}}}
	require.Equal(t, "", publishedInternalPath("/v2/"+key, nodeURL), "a path segment of the url that looks like a key")
	require.Equal(t, "", publishedInternalPath("/C/rpc", nodeURL), "a credential")
	require.Equal(t, "/v2", publishedInternalPath("/v2", common.NodeUrl{Url: "https://node.example.com/v2/" + key}), "a path segment that is no key")
}
