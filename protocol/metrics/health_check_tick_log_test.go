package metrics

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/utils"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// lockedBuffer is a bytes.Buffer the monitor's goroutine writes to while the test reads it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A health probe's tick writes no line: its verdict is smartrouter_overall_health and readiness,
// and a tick with no outcome of its own is chatter.
func TestRelaysMonitor_TickWritesNoLine(t *testing.T) {
	out := &lockedBuffer{}
	utils.SetGlobalLoggingLevel("info")
	restore := utils.SetStdLogger(zerolog.New(out).Level(zerolog.TraceLevel))
	t.Cleanup(func() {
		restore()
		utils.SetGlobalLoggingLevel("debug") // utils' package default
	})

	var probes atomic.Int32
	monitor := NewRelaysMonitor(5*time.Millisecond, 5*time.Millisecond, "test_chain", "jsonrpc")
	monitor.SetRelaySender(func() ProbeVerdict {
		probes.Add(1)
		return verdictOf(true)
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	monitor.Start(ctx)

	// The boot probe and at least three ticks.
	require.Eventually(t, func() bool { return probes.Load() >= 4 }, 5*time.Second, time.Millisecond)
	cancel()
	require.NotContains(t, out.String(), "Health Check Interval Check")
}
