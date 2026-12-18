package rpcsmartrouter

import (
	"net/http"
	"strings"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// A check that decided nothing about a node url (a gateway's 521 or 503) costs what the router does
// with the pass: boot holds the url, or refuses the check's service on it, until a check passes, and
// a re-verification of a provider in the pairing keeps them as they were (Q156, MAG-6424). The line
// says which. It used to say the url was held as a route's last url on every pass, also when a
// re-verification kept it in rotation.
func TestUndecidedCheckLines_SayWhatTheRouterDidWithTheURL(t *testing.T) {
	const (
		holding         = `"message":"holding this node url as a route's last url until a check passes: the check decided nothing"`
		keepingURL      = `"message":"keeping this node url as it was: the check decided nothing"`
		refusingService = `"message":"refusing one service for this url until its check passes: the check decided nothing"`
		keepingService  = `"message":"keeping one service of this url as it was: the check decided nothing"`
	)
	type pass struct {
		// fail makes the node answer a check with a gateway's status before the pass runs.
		fail func(node *listedNode)
		// want is a line the pass writes, with each of its texts; absent are lines it never writes.
		want   []string
		absent []string
	}
	chainID521 := func(node *listedNode) { node.failWith("eth_chainId", 521) }
	debug503 := func(node *listedNode) { node.failWith("debug_getRawHeader", http.StatusServiceUnavailable) }
	for _, tc := range []struct {
		name   string
		addons []string
		boot   pass
		// reverify, when set, is a re-verification of the provider in the pairing after boot.
		reverify *pass
	}{
		{
			name: "boot holds the url",
			boot: pass{fail: chainID521, want: []string{holding, `"verification":"chain-id"`}, absent: []string{keepingURL}},
		},
		{
			name:     "a re-verification keeps a url in rotation in rotation",
			boot:     pass{absent: []string{holding}},
			reverify: &pass{fail: chainID521, want: []string{keepingURL, `"state":"in_rotation"`, `"verification":"chain-id"`}, absent: []string{holding}},
		},
		{
			name:     "a re-verification keeps a held url held",
			boot:     pass{fail: chainID521, want: []string{holding}},
			reverify: &pass{want: []string{keepingURL, `"state":"held"`}, absent: []string{holding}},
		},
		{
			name:   "boot refuses the add-on's service",
			addons: []string{"debug"},
			boot:   pass{fail: debug503, want: []string{refusingService, `"service":"debug"`}, absent: []string{keepingService, holding}},
		},
		{
			name:     "a re-verification keeps the add-on's service admitted",
			addons:   []string{"debug"},
			boot:     pass{absent: []string{refusingService}},
			reverify: &pass{fail: debug503, want: []string{keepingService, `"service":"debug"`, `"state":"admitted"`}, absent: []string{refusingService, holding}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			captured := captureLogs(t)
			personality := upArchive
			if len(tc.addons) > 0 {
				personality = upDebug
			}
			node := newListedNode(t, personality)
			provider := staticProvider("ETH1", common.NodeUrl{Url: node.url, Addons: tc.addons})
			endpoint := `"endpoint":"` + metrics.NodeLogName(provider.Name, node.url) + `"`
			requireLines := func(lines []string, step pass) {
				t.Helper()
				for _, absent := range step.absent {
					for _, line := range lines {
						require.NotContains(t, line, absent)
					}
				}
				if len(step.want) > 0 {
					require.True(t, someLineHolds(lines, append([]string{endpoint}, step.want...)...), "no line holds %v:\n%s", step.want, strings.Join(lines, ""))
				}
			}

			if tc.boot.fail != nil {
				tc.boot.fail(node)
			}
			admissions := newAdmissionRegistry()
			bootAdmitted(t, admissions, provider)
			requireLines(captured.all(), tc.boot)
			if tc.reverify == nil {
				return
			}

			atBoot := len(captured.all())
			if tc.reverify.fail != nil {
				tc.reverify.fail(node)
			}
			paired := runCycles(t, reverifyInputsFor(t, admissions, provider), map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeSession(provider.Name)}, 1)
			require.Contains(t, paired, provider.Name, "the provider stays paired")
			requireLines(captured.all()[atBoot:], *tc.reverify)
		})
	}
}
