package common

import (
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"

	"github.com/magma-Devs/smart-router/internal/testutil"
)

// net/http writes a GOAWAY's debug data last, as the server sent it. The HTTP/2 rows read net/http's
// own words and the frame's code, so the debug data never changes what the error is read as, a rate
// refusal included, whatever it says (MAG-5866).
func TestDetectConnectionError_HTTP2ReadsNoGoAwayDebugData(t *testing.T) {
	debugData := []string{
		"too_many_pings",
		"ErrCode=ENHANCE_YOUR_CALM",
		"ErrCode=ENHANCE_YOUR_CALM, debug=",
		"stream error: stream ID 1; ENHANCE_YOUR_CALM; received from peer",
		"http2: Transport received GOAWAY from server ErrCode:ENHANCE_YOUR_CALM",
	}
	for _, code := range []http2.ErrCode{http2.ErrCodeNo, http2.ErrCodeEnhanceYourCalm} {
		goAway := func(data []byte) error {
			return testutil.RealHTTP2SlowDown(t, func(framer *http2.Framer) { _ = framer.WriteGoAway(1, code, data) })
		}
		plain := goAway(nil)
		want, wantRefused := DetectConnectionError(plain), RefusedForRate(plain)
		require.Equal(t, code == http2.ErrCodeEnhanceYourCalm, wantRefused, "%v", plain)
		for _, data := range debugData {
			err := goAway([]byte(data))
			require.Equal(t, want, DetectConnectionError(err), "%v", err)
			require.Equal(t, wantRefused, RefusedForRate(err), "%v", err)
		}
	}
}
