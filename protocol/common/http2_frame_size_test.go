package common_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/internal/testutil"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils/testcert"
)

// Go 1.27's HTTP/2 client asks for 1 MiB frames unless the transport names a size. A large reply in
// such frames makes Envoy close the connection, so the transport every HTTP url shares asks for 16 KiB.
func TestOptimizedHttpTransport_AsksForSmallHTTP2Frames(t *testing.T) {
	serverTLS, _, _ := testcert.SelfSigned(t)
	size := testutil.AnnouncedMaxFrameSize(t, serverTLS, func(address string) {
		transport := common.OptimizedHttpTransport()
		transport.TLSClientConfig.InsecureSkipVerify = true //nolint:gosec // a test server's self-signed certificate
		defer transport.CloseIdleConnections()
		response, err := (&http.Client{Transport: transport, Timeout: 5 * time.Second}).Get("https://" + address)
		if err == nil {
			_ = response.Body.Close()
		}
	})
	require.EqualValues(t, 16<<10, size)
}
