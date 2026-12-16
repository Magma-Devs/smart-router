package specvalidate

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// tezosErrorsSection is the errors section lava-specs proposes for TEZOS (MAG-6249), which TEZOST
// inherits: Octez's refusal of an injected operation whose signature is invalid. It cites the protocol
// that registers the error on the tezos organisation's GitHub mirror of Octez, at the commit GitLab
// tags octez-v26.0.
const tezosErrorsSection = `{"schema_version": 1, "rows": [
	{"id": "tezos.invalid_signature", "interface": "rest", "methods": ["POST /injection/operation"], "scope": "write",
		"contains": "The operation signature is invalid", "error": "CHAIN_INVALID_SIGNATURE",
		"source": "https://github.com/tezos/tezos-mirror/blob/39d08eeeb69828966bfa4eba86d7c9aa6bf759a6/src/proto_026_PtUSHuai/lib_protocol/operation_repr.ml#L2063-L2074"}]}`

func tezosCatalog(t *testing.T, section string) map[string]spectypes.Spec {
	t.Helper()
	return catalog(t,
		`{"index": "TEZOS", "enabled": true, "imports": [], "api_collections": [
			{"enabled": true, "collection_data": {"api_interface": "rest", "type": "POST"},
				"apis": [{"name": "/injection/operation", "enabled": true, "category": {"stateful": 1}},
					{"name": "/chains/main/blocks/head/helpers/preapply/operations", "enabled": true}]}],
		"errors": `+section+`}`,
		`{"index": "TEZOST", "enabled": true, "imports": ["TEZOS"], "api_collections": [
			{"enabled": true, "collection_data": {"api_interface": "rest", "type": "GET"}, "apis": []}]}`)
}

// The section passes the boot check on TEZOS and on TEZOST, which imports it. The same section citing
// a fork of the mirror fails it, so the pass is the allowlist's.
func TestTezosSectionPassesTheBootCheck(t *testing.T) {
	specs := tezosCatalog(t, tezosErrorsSection)
	for _, index := range []string{"TEZOS", "TEZOST"} {
		result := Chain(specs, index)
		require.Empty(t, result.Reason, index)
		require.Empty(t, result.Findings, index)
	}

	forked := strings.ReplaceAll(tezosErrorsSection, "github.com/tezos/", "github.com/a-fork/")
	result := Chain(tezosCatalog(t, forked), "TEZOS")
	require.NotEmpty(t, result.Findings)
	for _, finding := range result.Findings {
		require.Contains(t, finding.String(), "is not on the router's allowlist")
	}
}

// octezInjectionRefused is the trace Octez v26.0 answers a refused injection with, HTTP 500: the
// injection's own failure, then the prevalidator's, whose message is the protocol error's text
// (src/lib_shell/injection_directory.ml and src/lib_shell/prevalidator.ml).
func octezInjectionRefused(protocolError string) string {
	return `[{"kind":"permanent","id":"async_injection_failed"},{"kind":"temporary","id":"failure","msg":"Error while validating injected operation onExampleOperationHash:\nError:\n  ` + protocolError + `\n"}]`
}

// MAG-6249 Expected: no shape reads Octez's trace, a list, so the record is the body's text and the
// row finds the protocol error's words in it on an injection. A counter already used reads no row,
// and neither does the same refusal on a simulation, which is no write, or a gateway's 502: the
// router's own rows read them, as before.
func TestOctezInjectionRefusalsReadTheirRows(t *testing.T) {
	section := spectypes.ResolveErrors(tezosCatalog(t, tezosErrorsSection), "TEZOST")
	policy := common.NewChainErrorPolicy("TEZOST", section, true)
	require.NotNil(t, policy)
	scope := common.FamilyScope(common.ChainFamilyTezos)

	for _, tc := range []struct {
		name      string
		api       string
		isWrite   bool
		status    int
		body      string
		wantRow   string // "" when no row reads the reply
		wantError string
	}{
		{
			name: "an injection whose signature is invalid", api: "/injection/operation", isWrite: true, status: 500,
			body:    octezInjectionRefused("The operation signature is invalid"),
			wantRow: "tezos.invalid_signature", wantError: "CHAIN_INVALID_SIGNATURE",
		},
		{
			name: "an injection whose counter is already used", api: "/injection/operation", isWrite: true, status: 500,
			body: octezInjectionRefused("Counter 12 already used for contract tz1ExampleSource (expected 13)"),
		},
		{
			name: "the same refusal on a simulation, which is no write", api: "/chains/main/blocks/head/helpers/preapply/operations", status: 500,
			body: octezInjectionRefused("The operation signature is invalid"),
		},
		{
			name: "a gateway's 502", api: "/injection/operation", isWrite: true, status: 502,
			body: "<html><head><title>502 Bad Gateway</title></head></html>",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			method := common.ErrorRowMethod(spectypes.APIInterfaceRest, "POST", tc.api)
			kind, records := common.ReadRESTReply(policy.Shapes(), method, false, tc.status, []byte(tc.body))
			require.Equal(t, common.ReplyBare, kind)
			require.Len(t, records, 1)
			require.Equal(t, strings.TrimSpace(tc.body), records[0].Text, "the record is the body's text")
			verdict := policy.Classify(scope, records[0], common.ReplyContext{Method: method, IsWrite: tc.isWrite})
			if tc.wantRow == "" {
				require.Nil(t, verdict.Row, "row %v", verdict.Row)
				require.Equal(t, common.StageRouterRows, verdict.Stage)
				return
			}
			require.Equal(t, common.StageSpecRow, verdict.Stage)
			require.Equal(t, tc.wantRow, verdict.Row.ID)
			require.Equal(t, tc.wantError, verdict.Classified().Name)
		})
	}
}
