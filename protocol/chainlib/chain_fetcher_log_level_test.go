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

// A pass at --log-level info does not restate a check the url's config skips: that line is debug.
// A url with no checks stays a warning, the only warn/error line that counts it.
func TestVerifyPass_SkippedCheckLineIsDebug(t *testing.T) {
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
	require.Contains(t, logs, "no verifications for url", "the capture holds the pass's lines at info and above")
	require.NotContains(t, logs, "starting validation for url", "a debug line since MAG-5998")
	require.NotContains(t, logs, "Skipping Verification due to provider configuration")
}
