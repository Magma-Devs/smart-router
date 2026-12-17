package relaycore

import (
	"io"
	"runtime"
	"strings"
	"testing"

	"github.com/magma-Devs/smart-router/utils"
	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// The node-error line is debug whoever is to blame, and its payloads, the reply and the request as
// strings, are built only for a line that is written. The copies are read off the bytes SetResponse
// allocates for a reply that blames the endpoint, a large one less a small one, in replies: info,
// the first level that drops the line, allocates the payload's copies fewer than debug.
func TestResultsManager_NodeErrorPayloadIsBuiltOnlyAtDebug(t *testing.T) {
	protocolMessage := graphQLResultsProtocolMessage(t, graphQLResultsCheckpointRead)
	restore := utils.SetStdLogger(zerolog.New(io.Discard))
	t.Cleanup(func() {
		utils.SetGlobalLoggingLevel("debug")
		restore()
	})

	small := graphQLErrorReply("boom", "INTERNAL_SERVER_ERROR")
	large := `{"data":{"filler":"` + strings.Repeat("ab", 1<<17) + `"},"errors":[{"message":"boom","extensions":{"code":"INTERNAL_SERVER_ERROR"}}]}`
	allocated := func(reply string) float64 {
		const runs = 20
		set := func() {
			require.Error(t, NewResultsManager(1, "SUI").SetResponse(graphQLNodeErrorResponse("provider-a", reply), protocolMessage))
		}
		set() // warm the parsers and the pools
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		for range runs {
			set()
		}
		runtime.ReadMemStats(&after)
		return float64(after.TotalAlloc-before.TotalAlloc) / runs
	}
	repliesAllocatedAt := func(level string) float64 {
		utils.SetGlobalLoggingLevel(level)
		return (allocated(large) - allocated(small)) / float64(len(large))
	}

	atInfo, atDebug := repliesAllocatedAt("info"), repliesAllocatedAt("debug")
	// Building the payload copies the reply into a string once, a whole reply. The redaction copies it
	// again only when it takes bytes out (RedactGraphQLSignedBytes returns the text itself otherwise,
	// MAG-6268), and this filler holds none. Half a reply is the line between built and not built.
	require.Greater(t, atDebug-atInfo, 0.5, "replies allocated for the payload at debug and not at info (debug %.2f, info %.2f)", atDebug, atInfo)
}
