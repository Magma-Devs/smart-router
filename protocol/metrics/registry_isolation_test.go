package metrics

import (
	"reflect"
	"testing"
	"unsafe"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// Every collector the manager holds is registered on the registry it was given, so a test's
// manager (newTestMetricsManager) shares no series with another test's or with the default
// registry (MAG-4879). It walks the manager's fields, so a collector added later is checked too:
// one registered on prometheus.DefaultRegisterer instead registers on the given registry without
// a complaint, and fails here, as does one the constructor never builds. The setters' nil guards
// would leave that one's series missing without a word. TestMetricsManager_RegistryOption checks
// one collector end to end.
func TestMetricsManager_EveryCollectorIsOnTheGivenRegistry(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewSmartRouterMetricsManager(SmartRouterMetricsManagerOptions{Registry: registry})
	require.NotNil(t, m)

	collectorType := reflect.TypeOf((*prometheus.Collector)(nil)).Elem()
	manager := reflect.ValueOf(m).Elem()
	checked := 0
	for i := range manager.NumField() {
		field := manager.Type().Field(i)
		if !field.Type.Implements(collectorType) {
			continue
		}
		value := manager.Field(i)
		require.False(t, (value.Kind() == reflect.Pointer || value.Kind() == reflect.Interface) && value.IsNil(),
			"%s is never built: NewSmartRouterMetricsManager has no line for it", field.Name)
		// The fields are unexported, so each is read through its address.
		collector, isCollector := reflect.NewAt(value.Type(), unsafe.Pointer(value.UnsafeAddr())).Elem().Interface().(prometheus.Collector)
		require.True(t, isCollector, field.Name)
		var already prometheus.AlreadyRegisteredError
		require.ErrorAs(t, registry.Register(collector), &already, "%s is not on the registry the manager was given", field.Name)
		checked++
	}
	require.Positive(t, checked, "the manager holds collectors")
	t.Logf("%d collectors checked", checked)
}
