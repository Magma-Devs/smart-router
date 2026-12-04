package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/staticspec"
	"github.com/magma-Devs/smart-router/utils"
)

// bootTestBaseURL is the one configured url of the router bootRouterCommand runs. On AVAX it has no
// internal-path, and the router derives one url from it per internal path of the AVAX spec.
const bootTestBaseURL = "https://avax-node.test/ext/bc"

// bootTestConfig is a router with one listener on chain and one provider for it on bootTestBaseURL.
func bootTestConfig(chain string) string {
	return `metrics-listen-address: "disabled"
endpoints:
  - listen-address: "127.0.0.1:0"
    chain-id: "` + chain + `"
    api-interface: "jsonrpc"
    network-address: "127.0.0.1:0"
direct-rpc:
  - name: "node-a"
    chain-id: "` + chain + `"
    api-interface: "jsonrpc"
    node-urls:
      - url: "` + bootTestBaseURL + `"
`
}

// avalancheCatalog is the spec catalog of a router whose bundle holds the AVAX spec and the
// ETH1 spec it imports.
func avalancheCatalog(t *testing.T) *staticspec.SpecCatalog {
	t.Helper()
	bundle := t.TempDir()
	for source, name := range map[string]string{"../../specs/ethereum.json": "ethereum.json", "testdata/specs/avalanche.json": "avalanche.json"} {
		raw, err := os.ReadFile(source)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(bundle, name), raw, 0o600))
	}
	catalog, err := staticspec.LoadSpecCatalog(context.Background(), bundle, nil, "", "")
	require.NoError(t, err)
	return catalog
}

// stubSpecLoads makes every spec load of the test return catalog and err, after running atCall,
// and counts the loads.
func stubSpecLoads(t *testing.T, catalog *staticspec.SpecCatalog, err error, atCall func()) *atomic.Int32 {
	t.Helper()
	var loads atomic.Int32
	prev := loadSpecCatalog
	loadSpecCatalog = func(context.Context, string, []string, string, string) (*staticspec.SpecCatalog, error) {
		loads.Add(1)
		if atCall != nil {
			atCall()
		}
		return catalog, err
	}
	t.Cleanup(func() { loadSpecCatalog = prev })
	return &loads
}

// bootRouterCommand runs the router command on bootTestConfig(chain) with extraArgs, with the log
// written as JSON to logPath, and returns the command's error.
func bootRouterCommand(t *testing.T, logPath, chain string, extraArgs ...string) error {
	t.Helper()
	config := filepath.Join(t.TempDir(), "router.yml")
	require.NoError(t, os.WriteFile(config, []byte(bootTestConfig(chain)), 0o600))
	logFile, err := os.Create(logPath)
	require.NoError(t, err)

	prevStderr, prevJSON := os.Stderr, utils.JsonFormat
	viper.Reset()
	t.Cleanup(func() {
		os.Stderr = prevStderr
		utils.JsonFormat = prevJSON
		utils.SetGlobalLoggingLevel("debug") // utils' package default
		viper.Reset()
		logFile.Close()
	})
	os.Stderr = logFile

	cmd := CreateRPCSmartRouterCobraCommand()
	cmd.SetArgs(append([]string{config, "--log-format", "json", "--log-level", "info"}, extraArgs...))
	return cmd.Execute()
}

type bootEventURL struct {
	Fingerprint string `json:"fingerprint"`
	Derived     []struct {
		Fingerprint  string `json:"fingerprint"`
		InternalPath string `json:"internal_path"`
	} `json:"derived"`
}

// configEffectiveLines are the config_effective events in the log at logPath, each url of each
// provider in order.
func configEffectiveLines(t *testing.T, logPath string) [][]bootEventURL {
	t.Helper()
	raw, err := os.ReadFile(logPath)
	require.NoError(t, err)
	var events [][]bootEventURL
	for _, line := range strings.Split(string(raw), "\n") {
		var event struct {
			Event     string `json:"event"`
			Providers []struct {
				URLs []bootEventURL `json:"urls"`
			} `json:"providers"`
		}
		if json.Unmarshal([]byte(line), &event) != nil || event.Event != configEffectiveEvent {
			continue
		}
		var urls []bootEventURL
		for _, provider := range event.Providers {
			urls = append(urls, provider.URLs...)
		}
		events = append(events, urls)
	}
	return events
}

// The command loads the specs once, before config_effective, and the event names the urls the
// router derives from the configured url. The cache flag stops the command right after the event.
func TestRouterCommand_LoadsSpecsOnceBeforeConfigEffective(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "router.log")
	var eventsAtLoad atomic.Int32
	loads := stubSpecLoads(t, avalancheCatalog(t), nil, func() {
		eventsAtLoad.Store(int32(len(configEffectiveLines(t, logPath))))
	})

	err := bootRouterCommand(t, logPath, "AVAX", "--cache-max-entry-bytes=-1")
	require.ErrorContains(t, err, "invalid cache configuration")
	require.Equal(t, int32(1), loads.Load(), "the command loads the specs once")
	require.Equal(t, int32(0), eventsAtLoad.Load(), "the specs load before config_effective is written")

	events := configEffectiveLines(t, logPath)
	require.Len(t, events, 1)
	require.Len(t, events[0], 1)
	got := map[string]string{}
	for _, derived := range events[0][0].Derived {
		got[derived.InternalPath] = derived.Fingerprint
	}
	want := map[string]string{}
	for _, path := range []string{"/C/avax", "/P", "/X"} {
		want[path] = metrics.URLFingerprint(bootTestBaseURL + path)
	}
	require.Equal(t, want, got)
}

// A router whose specs do not load writes config_effective with no derived url and exits with the
// spec error.
func TestRouterCommand_SpecLoadFailureWritesConfigEffectiveAndExits(t *testing.T) {
	logPath := filepath.Join(t.TempDir(), "router.log")
	loads := stubSpecLoads(t, nil, errors.New("spec source unreachable"), nil)

	err := bootRouterCommand(t, logPath, "AVAX")
	require.ErrorContains(t, err, "failed loading specs")
	require.ErrorContains(t, err, "spec source unreachable")
	require.Equal(t, int32(1), loads.Load())

	events := configEffectiveLines(t, logPath)
	require.Len(t, events, 1, "the event is written although the specs failed")
	require.Len(t, events[0], 1)
	require.Equal(t, metrics.URLFingerprint(bootTestBaseURL), events[0][0].Fingerprint)
	require.NotNil(t, events[0][0].Derived, "derived is written as []")
	require.Empty(t, events[0][0].Derived)
}

// The command hands its specs to Start, which loads none of its own. The chain is in no spec, so
// Start's one endpoint fails on it and the command returns.
func TestRouterCommand_HandsItsSpecsToStart(t *testing.T) {
	t.Setenv("OTEL_SDK_DISABLED", "true")
	loads := stubSpecLoads(t, avalancheCatalog(t), nil, nil)

	err := bootRouterCommand(t, filepath.Join(t.TempDir(), "router.log"), "NOSPEC")
	require.ErrorContains(t, err, "failed loading static spec")
	require.Equal(t, int32(1), loads.Load(), "the specs load once for the process")
}

// Start loads no specs when it is given the command's, and loads them itself when it is given none.
func TestStart_LoadsSpecsOnlyWhenNotGivenThem(t *testing.T) {
	catalog := avalancheCatalog(t)
	for _, tc := range []struct {
		name  string
		given *staticspec.SpecCatalog
		loads int32
	}{
		{name: "given the command's catalog", given: catalog, loads: 0},
		{name: "given none", given: nil, loads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			loads := stubSpecLoads(t, catalog, nil, nil)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			options := &rpcSmartRouterStartOptions{
				strategy:                 provideroptimizer.StrategyBalanced,
				cmdFlags:                 common.ConsumerCmdFlags{RelaysHealthIntervalFlag: time.Minute},
				analyticsServerAddresses: AnalyticsServerAddresses{MetricsListenAddress: metrics.DisabledFlagOption},
				specCatalog:              tc.given,
			}
			rpsr := &RPCSmartRouter{}
			require.NoError(t, rpsr.Start(ctx, options))
			require.Equal(t, tc.loads, loads.Load())
			require.Same(t, catalog, options.specCatalog)
		})
	}
}
