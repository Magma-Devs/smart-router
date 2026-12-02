package routersession

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRequestEndpointHealthUsesDistinctProvidersOfOneRequest(t *testing.T) {
	var request, otherRequest RequestEndpointHealth
	endpoint := &Endpoint{Enabled: true}
	request.RecordNodeError("a", endpoint)
	otherRequest.RecordSuccess("b")
	request.RecordSuccess("a")
	secondURL := &Endpoint{Enabled: true}
	request.RecordNodeError("a", secondURL)
	require.Zero(t, endpoint.ConnectionRefusals)
	require.Zero(t, secondURL.ConnectionRefusals)

	request.RecordSuccess("b")
	request.RecordSuccess("b")
	require.EqualValues(t, 1, endpoint.ConnectionRefusals)
	require.EqualValues(t, 1, secondURL.ConnectionRefusals)
	request.RecordNodeError("a", endpoint)
	require.EqualValues(t, 2, endpoint.ConnectionRefusals)
}

func TestRequestEndpointHealthPreservesReset(t *testing.T) {
	for _, initial := range []uint64{0, 1} {
		endpoint := &Endpoint{Enabled: true, ConnectionRefusals: initial}
		var request RequestEndpointHealth
		request.RecordNodeError("a", endpoint)
		endpoint.ResetHealth()
		request.RecordNodeError("a", endpoint)
		request.RecordSuccess("b")
		require.EqualValues(t, 1, endpoint.ConnectionRefusals)
	}

	withBenchAfter(t, 1)
	endpoint := &Endpoint{Enabled: true}
	var request RequestEndpointHealth
	request.RecordNodeError("a", endpoint)
	endpoint.MarkUnhealthy(EndpointDisableUnreachable)
	require.True(t, endpoint.RecordProbeVerdict(time.Now().Add(time.Second), true, 1))
	request.RecordSuccess("b")
	require.True(t, endpoint.IsEnabled())
}

func TestRequestEndpointHealthConcurrentResults(t *testing.T) {
	withBenchAfter(t, 100)
	const attempts = 12
	var request RequestEndpointHealth
	endpoint := &Endpoint{Enabled: true}
	var wg sync.WaitGroup
	for range attempts {
		wg.Go(func() { request.RecordNodeError("a", endpoint) })
		wg.Go(func() { request.RecordSuccess("b") })
	}
	wg.Wait()
	require.EqualValues(t, attempts, endpoint.ConnectionRefusals)
}
