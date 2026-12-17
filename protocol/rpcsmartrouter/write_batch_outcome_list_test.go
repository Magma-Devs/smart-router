package rpcsmartrouter

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// A batch of writes alone, which is not split, carries Router-Write-Outcome with one value per request
// in the batch's order, notifications included, as a split batch does (Part I §2: "on a batch, one
// value per element in the client's element order"; R-O): never one value for the whole batch.
func TestWriteBatch_AWriteOnlyBatchCarriesOneOutcomePerRequest(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	requests := []batchRequest{{write: true, id: `"a"`}, {write: true}, {write: true, id: `"b"`}}
	for _, b := range batchInterfaces {
		for _, tc := range []struct {
			name      string
			upstreams func(t *testing.T) []string
			pinned    bool
			outcome   string
		}{
			{"every copy may have run", func(t *testing.T) []string {
				return []string{
					answeringUpstream(t, http.StatusServiceUnavailable, `{"message":"down"}`, "application/json"),
					answeringUpstream(t, http.StatusServiceUnavailable, `{"message":"down"}`, "application/json"),
				}
			}, false, writeOutcomeUnknown},
			{"every copy refused it", func(t *testing.T) []string {
				return []string{
					answeringUpstream(t, http.StatusForbidden, `{"message":"forbidden"}`, "application/json"),
					answeringUpstream(t, http.StatusForbidden, `{"message":"forbidden"}`, "application/json"),
				}
			}, false, writeOutcomeRejected},
			{"refused before any provider is asked", func(t *testing.T) []string {
				return []string{answeringUpstream(t, http.StatusOK, `{}`, "application/json")}
			}, true, writeOutcomeNotSent},
		} {
			t.Run(b.name+": "+tc.name, func(t *testing.T) {
				iface := writeIface(b.name+" batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(requests))
				if tc.pinned {
					iface = pinnedAndBlocked(iface)
				}
				read := startFailedReplyRouter(t, iface, tc.upstreams(t)...)()
				require.Equal(t, batchOutcomeList(requests, tc.outcome), read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), read.body)
				require.Len(t, read.header.Values(common.WRITE_OUTCOME_HEADER_NAME), 1, "one header, a list")
			})
		}
	}
}
