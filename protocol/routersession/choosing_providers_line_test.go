package routersession

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// choosingProvidersLines runs the rest of the test at debug and returns a reader of the "Choosing
// providers" lines written since, each with whether csm.lock was free when it was written. A reader
// that holds the lock for a moment (a probe) is waited out; the goroutine writing the line, if it
// holds the lock, never lets go, and the line reads as written under it.
func choosingProvidersLines(t *testing.T, csm *ConsumerSessionManager) func() []choosingProvidersLine {
	t.Helper()
	var (
		mu    sync.Mutex
		lines []choosingProvidersLine
	)
	writer := zerolog.SyncWriter(writerFunc(func(p []byte) (int, error) {
		if !bytes.Contains(p, []byte(`"message":"Choosing providers"`)) {
			return len(p), nil
		}
		free := false
		for deadline := time.Now().Add(200 * time.Millisecond); !free && time.Now().Before(deadline); {
			if free = csm.lock.TryLock(); free {
				csm.lock.Unlock()
			} else {
				time.Sleep(time.Millisecond)
			}
		}
		record := map[string]any{}
		require.NoError(t, json.Unmarshal(p, &record))
		mu.Lock()
		lines = append(lines, choosingProvidersLine{record: record, lockFree: free})
		mu.Unlock()
		return len(p), nil
	}))
	restore := utils.SetStdLogger(zerolog.New(io.Discard))
	utils.SetGlobalLoggingLevel("debug")
	utils.SetStdLogger(zerolog.New(writer))
	t.Cleanup(func() {
		utils.SetGlobalLoggingLevel("debug")
		restore()
	})
	return func() []choosingProvidersLine {
		mu.Lock()
		defer mu.Unlock()
		return append([]choosingProvidersLine(nil), lines...)
	}
}

type choosingProvidersLine struct {
	record   map[string]any
	lockFree bool
}

type writerFunc func(p []byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// A session selection writes its "Choosing providers" line once csm.lock is released, with the
// fields the line had when it was written under the lock: the ignored set as the selection saw it,
// before the caller adds the provider it took.
func TestChoosingProviders_WrittenOutsideTheLock(t *testing.T) {
	csm := CreateConsumerSessionManager()
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, createPairingList("", true), nil))
	time.Sleep(5 * time.Millisecond) // let probes finish
	read := choosingProvidersLines(t, csm)
	ctx := utils.WithUniqueIdentifier(context.Background(), 4242)

	ignored := &ignoredProviders{providers: map[string]struct{}{}, currentEpoch: firstEpochHeight}
	sessions, err := csm.getValidConsumerSessionsWithProvider(ctx, 1, ignored, cuForFirstRequest, servicedBlockNumber, "", nil, nil, common.NO_STATE, 0, "", "", 0, 0)
	require.NoError(t, err)
	require.Len(t, sessions, 1)
	var chosen string
	for address := range sessions {
		chosen = address
	}
	require.Contains(t, ignored.providers, chosen, "the caller adds the provider it took to the ignored set")

	lines := read()
	require.Len(t, lines, 1)
	line := lines[0]
	require.True(t, line.lockFree, "the line is written with csm.lock released")
	require.Equal(t, "debug", line.record["level"])
	require.Equal(t, "4242", line.record["GUID"])
	require.Equal(t, chosen, line.record["chosenProviders"])
	require.Equal(t, "map[]", line.record["ignoredProvidersList"], "the ignored set as the selection saw it")
	validAddresses, _ := line.record["validAddresses"].(string)
	require.Contains(t, validAddresses, chosen)
	for _, key := range []string{"addon", "extensions", "stateful"} {
		require.Contains(t, line.record, key)
	}

	// stickyCandidate selects under the lock too.
	_, err = csm.stickyCandidate(ctx, cuForFirstRequest, servicedBlockNumber, "", nil, nil, common.NO_STATE)
	require.NoError(t, err)
	lines = read()
	require.Len(t, lines, 2)
	require.True(t, lines[1].lockFree, "stickyCandidate's line is written with csm.lock released")
}

// Below debug a selection records nothing, so it copies nothing. Info is the first level that
// drops the line.
func TestChoosingProviders_RecordsNothingBelowDebug(t *testing.T) {
	restore := utils.SetStdLogger(zerolog.New(io.Discard))
	utils.SetGlobalLoggingLevel("info")
	t.Cleanup(func() {
		utils.SetGlobalLoggingLevel("debug")
		restore()
	})
	var choices providerChoices
	choices.record(context.Background(), []string{"a"}, map[string]struct{}{}, []string{"a"}, "", nil, common.NO_STATE)
	require.Empty(t, choices.choices)
}
