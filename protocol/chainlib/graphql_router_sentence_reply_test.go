package chainlib

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// A GraphQL request that fails for a reason the router states in a sentence of its own
// (common.RouterSentence) is answered with that sentence alone, as the gRPC listener answers it, and
// not only when it is a pin the router cannot use: a cross-validation the router cannot staff and an
// empty pool get theirs too. The status stays 500, the request's guid is in the body and in
// Router-Guid, and none of the fields the router logs beside the sentence reach the reply. Masked
// builds answer it the same way. Each error is built the way the router builds it.
func TestGraphQL_AFailureThatCarriesARouterSentenceIsAnsweredWithTheSentenceAlone(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	providers := append(append([]string(nil), configuredProviderNames...), configuredHostPortName)
	const groupLabel = "group-label-epsilon"
	failures := []struct {
		name, sentence string
		err            error
		// logged are the fields the router logs beside the sentence, as its error text writes them.
		logged []string
	}{
		{
			// rpcsmartrouter_server.go: the requested maxParticipants exceeds the candidates.
			name:     "cross-validation capacity",
			sentence: "requested cross-validation maxParticipants exceeds available candidate endpoints",
			err: common.WithRouterSentence("requested cross-validation maxParticipants exceeds available candidate endpoints",
				utils.FormatError("requested cross-validation maxParticipants exceeds available candidate endpoints", routersession.PairingListEmptyError,
					utils.LogAttr("maxParticipants", 5),
					utils.LogAttr("candidateEndpoints", 3),
					utils.LogAttr("method", "query"),
					utils.LogAttr("addon", ""),
					utils.LogAttr("extensions", []string{}))),
			logged: []string{"maxParticipants:", "candidateEndpoints:"},
		},
		{
			// rpcsmartrouter_server.go: per-group cross-validation with too few groups that can each agree.
			name:     "cross-validation groups",
			sentence: "per-group cross-validation: too few candidate groups have enough providers to each reach the agreement threshold",
			err: common.WithRouterSentence("per-group cross-validation: too few candidate groups have enough providers to each reach the agreement threshold",
				utils.FormatError("per-group cross-validation: too few candidate groups have enough providers to each reach the agreement threshold", routersession.PairingListEmptyError,
					utils.LogAttr("minGroups", 2),
					utils.LogAttr("agreementThreshold", 2),
					utils.LogAttr("groupsWithEnoughProviders", 1),
					utils.LogAttr("candidateGroupCounts", map[string]int{groupLabel: 1}),
					utils.LogAttr("method", "query"))),
			logged: []string{"candidateGroupCounts:", groupLabel},
		},
		{
			// consumer_session_manager.go: no valid provider is left and none on the blocked list either.
			name:     "empty pool",
			sentence: routersession.PairingListEmptyError.Error(),
			err: utils.FormatError("SUIG could not get a provider address from blocked provider list", routersession.PairingListEmptyError,
				utils.LogAttr("csm.currentlyBlockedProviderAddresses", providers),
				utils.LogAttr("addons", ""),
				utils.LogAttr("extensions", []string{}),
				utils.LogAttr("ignoredProviders", providers)),
			logged: []string{"currentlyBlockedProviderAddresses:", "ignoredProviders:"},
		},
	}
	for _, masked := range []string{"false", "true"} {
		t.Run("masked errors "+masked, func(t *testing.T) {
			original := metrics.ReturnMaskedErrors
			metrics.ReturnMaskedErrors = masked
			t.Cleanup(func() { metrics.ReturnMaskedErrors = original })

			for _, failure := range failures {
				t.Run(failure.name, func(t *testing.T) {
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					relay := &recordingRelaySender{send: answeringWith(nil, failure.err)}
					addr := serveGoldenListener(t, ctx, spectypes.APIInterfaceGraphQL, relay)

					status, header, respBody := sendToListener(t, ctx, http.MethodPost, "http://"+addr+"/graphql", `{"query":"{ chainIdentifier }"}`)
					text := string(respBody)

					require.Equal(t, http.StatusInternalServerError, status, "%s", text)
					for _, leaked := range append(append(append([]string(nil), providers...), failure.logged...), "ErrMsg") {
						require.NotContains(t, text, leaked, "the reply holds the sentence alone")
					}
					guid := header.Get(common.GUID_HEADER_NAME)
					require.NotEmpty(t, guid, "the reply carries the request's id")
					var reply struct {
						Error string `json:"error"`
					}
					require.NoError(t, json.Unmarshal(respBody, &reply), text)
					requireSentenceEnvelope(t, reply.Error, guid, failure.sentence)
				})
			}
		})
	}
}
