package rpcsmartrouter

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	commonlib "github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/stretchr/testify/require"
)

// logLines is the JSON log lines in logs whose message is message and whose endpoint is
// one of endpoints. The capture holds the process's stderr logger, so it also gets the
// lines of goroutines other tests left running. Matching the endpoint, a url of this test's
// own fake upstreams, keeps their lines out of the counts.
func logLines(t *testing.T, logs, message string, endpoints ...string) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for _, raw := range strings.Split(logs, "\n") {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		var line map[string]any
		if json.Unmarshal([]byte(raw), &line) != nil {
			continue
		}
		if line["message"] != message {
			continue
		}
		if endpoint, ok := line["endpoint"].(string); ok && slices.Contains(endpoints, endpoint) {
			lines = append(lines, line)
		}
	}
	return lines
}

const (
	urlRefusedLine = "refusing node url"
	urlGracedLine  = "node url failed its checks; kept under the grace"
)

// A url verification refuses is logged as refused once the refusal takes effect, and as kept
// while the grace keeps it serving (MAG-5731). At boot no grace applies: the url is refused
// at once. A url that served keeps its place for its first failed pass, which says so with
// its strike, and the second failed pass in a row refuses it. A url already refused is not
// logged as refused again. Before, every pass that failed the url wrote "refusing node url",
// while the grace kept it serving.
func TestURLRefusalLogs_SayWhatTheRefusalDoes(t *testing.T) {
	t.Run("at boot the url is refused at once", func(t *testing.T) {
		up := newFakeUpstreams(t) // sets the process's log level once: capture after it
		read := captureAtInfo(t)
		const bad = "/ul/boot/b/node"
		up.become(bad, upWrongChain)
		provider := staticProvider("ETH1", commonlib.NodeUrl{Url: up.httpURL("/ul/boot/a/" + upArchive)}, commonlib.NodeUrl{Url: up.httpURL(bad)})
		provider.Name = "booted"
		newPairedRetryRig(t, provider)
		endpoints := []string{metrics.NodeLogName(provider.Name, up.httpURL("/ul/boot/a/"+upArchive)), metrics.NodeLogName(provider.Name, up.httpURL(bad))}

		refused := logLines(t, read(), urlRefusedLine, endpoints...)
		require.Len(t, refused, 1)
		require.Equal(t, endpoints[1], refused[0]["endpoint"])
		require.NotContains(t, refused[0], "strike", "no grace applies")
		require.Empty(t, logLines(t, read(), urlGracedLine, endpoints...))
	})

	t.Run("a url that served is kept for one failed pass, then refused", func(t *testing.T) {
		up := newFakeUpstreams(t)
		read := captureAtInfo(t)
		const flaky = "/ul/grace/b/node"
		up.become(flaky, upArchive)
		provider := staticProvider("ETH1", commonlib.NodeUrl{Url: up.httpURL("/ul/grace/a/" + upArchive)}, commonlib.NodeUrl{Url: up.httpURL(flaky)})
		provider.Name = "graced"
		rig := newPairedRetryRig(t, provider)
		endpoint := metrics.NodeLogName(provider.Name, up.httpURL(flaky))
		endpoints := []string{metrics.NodeLogName(provider.Name, up.httpURL("/ul/grace/a/"+upArchive)), endpoint}
		require.Empty(t, logLines(t, read(), urlRefusedLine, endpoints...), "setup: both urls pass at boot")

		up.become(flaky, upWrongChain)
		rig.rpsr.reverifyChain(t.Context(), rig.chainKey)
		graced := logLines(t, read(), urlGracedLine, endpoints...)
		require.Len(t, graced, 1, "the first failed pass keeps the url")
		require.Equal(t, endpoint, graced[0]["endpoint"])
		require.Equal(t, "1", fmt.Sprint(graced[0]["strike"]))
		require.Equal(t, fmt.Sprint(reverifyDemoteThreshold), fmt.Sprint(graced[0]["of"]))
		require.Empty(t, logLines(t, read(), urlRefusedLine, endpoints...), "and refuses nothing yet")
		require.False(t, rig.admissions.admissionFor(provider).URLRefused(1), "the url still serves")

		rig.rpsr.reverifyChain(t.Context(), rig.chainKey)
		refused := logLines(t, read(), urlRefusedLine, endpoints...)
		require.Len(t, refused, 1, "the second failed pass in a row refuses it")
		require.Equal(t, endpoint, refused[0]["endpoint"])
		require.Equal(t, "2", fmt.Sprint(refused[0]["strike"]))
		require.True(t, rig.admissions.admissionFor(provider).URLRefused(1))

		rig.rpsr.reverifyChain(t.Context(), rig.chainKey)
		require.Len(t, logLines(t, read(), urlRefusedLine, endpoints...), 1, "a url already refused is not logged as refused again")
		require.Len(t, logLines(t, read(), urlGracedLine, endpoints...), 1)
	})
}
