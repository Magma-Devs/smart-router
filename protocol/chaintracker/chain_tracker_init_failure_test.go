package chaintracker

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/stretchr/testify/require"
)

// A tracker that cannot start for want of a gRPC method definition is the router's gap, not the
// node's failure (MAG-5134): init returns the failure without an error line, which a url held for
// it would otherwise write on every start retry. Any other failure is still an error line.
func TestInitFailure_AMissingMethodDefinitionWritesNoErrorLine(t *testing.T) {
	utils.EnableDebugLogBuffer(1000)
	t.Cleanup(utils.DisableDebugLogBuffer)
	errorLines := func() int {
		n := 0
		for _, record := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 1000) {
			if strings.Contains(string(record), `"level":"error"`) && strings.Contains(string(record), "chain tracker creation error") {
				n++
			}
		}
		return n
	}
	endpoint := routersession.RPCProviderEndpoint{ChainID: "GRPCHELD", ApiInterface: "grpc"}

	noDefinition := initFailure(fmt.Errorf("fetch: %w", routersession.ErrNoMethodDescriptor), endpoint)
	require.ErrorIs(t, noDefinition, routersession.ErrNoMethodDescriptor, "the cause is kept")
	require.Zero(t, errorLines(), "no error line for a missing definition")

	other := initFailure(errors.New("connection refused"), endpoint)
	require.Error(t, other)
	require.Equal(t, 1, errorLines(), "any other failure is an error line")
}
