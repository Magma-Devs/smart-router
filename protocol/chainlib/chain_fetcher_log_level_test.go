package chainlib

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// syncBuffer is a buffer the pass's goroutines can log to while the test reads it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// A pass at --log-level info does not restate the url's static config: a url with no checks and a
// check the url skips are written at debug. The pass's own start line stays at info.
func TestVerifyPass_StaticConfigLinesAreDebug(t *testing.T) {
	utils.SetGlobalLoggingLevel("info")
	t.Cleanup(func() { utils.SetGlobalLoggingLevel("debug") })
	sink := &syncBuffer{}
	t.Cleanup(utils.SetStdLogger(zerolog.New(sink).Level(zerolog.InfoLevel)))

	bare := common.NodeUrl{Url: "https://bare"}
	_, err := newValidationFetcher(t, bare, nil, nil).ValidateCollections(context.Background())
	require.NoError(t, err)

	skipping := common.NodeUrl{Url: "https://skipping", Addons: []string{"archive"}, SkipVerifications: []string{common.SkipVerificationsWildcard}}
	_, err = newValidationFetcher(t, skipping, []VerificationContainer{archiveOnBaseCollection()}, errors.New("down")).ValidateCollections(context.Background())
	require.NoError(t, err)

	logs := sink.String()
	require.Contains(t, logs, "starting validation for url", "the capture holds the pass's info lines")
	require.NotContains(t, logs, "no verifications for url")
	require.NotContains(t, logs, "Skipping Verification due to provider configuration")
}
