package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// smartrouter_spec_write_rows (PRD §9; MAG-5609): 1 for the chain and interface whose write rows act,
// 0 for its other interfaces, for a chain that inherits the rows without declaring write_rows, and at
// every stage short of all.
func TestSetSpecWriteRows_ReadsOneOnlyWhereTheChainsWriteRowsAct(t *testing.T) {
	m := newTestMetricsManager(t)
	previous := common.CurrentSpecRowsStage()
	t.Cleanup(func() { common.SetSpecRowsStage(previous) })
	declaring := common.NewChainErrorPolicy("WRITEROWS", &spectypes.ErrorsSection{
		SchemaVersion: spectypes.ErrorsSchemaVersion,
		WriteRows:     []string{spectypes.APIInterfaceRest},
		Rows:          []*spectypes.ErrorRow{{ID: "cosmossdk.ok", Interface: spectypes.InterfaceList{"rest"}, Methods: []string{"POST /cosmos/tx/v1beta1/txs"}, Answer: true, Write: spectypes.ErrorWriteTookIt}},
	}, true)
	inheriting := common.NewChainErrorPolicy("WRITEROWSKID", &spectypes.ErrorsSection{
		SchemaVersion: spectypes.ErrorsSchemaVersion,
		Rows:          declaring.Section().Rows,
	}, true)
	publish := func() {
		for _, apiInterface := range []string{spectypes.APIInterfaceRest, spectypes.APIInterfaceGrpc} {
			m.SetSpecWriteRows("WRITEROWS", apiInterface, declaring.WriteRowsAct(apiInterface))
			m.SetSpecWriteRows("WRITEROWSKID", apiInterface, inheriting.WriteRowsAct(apiInterface))
		}
	}
	read := func(chainID, apiInterface string) float64 {
		return testutil.ToFloat64(m.specWriteRows.WithLabelValues(chainID, apiInterface))
	}

	common.SetSpecRowsStage(common.SpecRowsStageReads)
	publish()
	require.Zero(t, read("WRITEROWS", "rest"), "reads: write rows don't act yet")

	common.SetSpecRowsStage(common.SpecRowsStageAll)
	publish()
	require.Equal(t, 1.0, read("WRITEROWS", "rest"))
	require.Zero(t, read("WRITEROWS", "grpc"))
	require.Zero(t, read("WRITEROWSKID", "rest"), "write_rows is never inherited")
	require.Zero(t, read("WRITEROWSKID", "grpc"))
}
