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
// one collector end to end. The manager is built with --additional-cache-metrics, which builds
// every collector it can hold.
func TestMetricsManager_EveryCollectorIsOnTheGivenRegistry(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewSmartRouterMetricsManager(SmartRouterMetricsManagerOptions{Registry: registry, AdditionalCacheMetrics: true})
	require.NotNil(t, m)

	// The registry's families by name: a field behind label aliases (label_alias.go) is registered
	// as its wrapper, whose descriptor names the same family with more labels.
	registered := map[string]bool{}
	registeredDescs := make(chan *prometheus.Desc, 256)
	go func() {
		registry.Describe(registeredDescs)
		close(registeredDescs)
	}()
	for desc := range registeredDescs {
		parts, err := DescPartsOf(desc)
		require.NoError(t, err)
		registered[parts.Name] = true
	}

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
		fieldDescs := make(chan *prometheus.Desc, 16)
		go func() {
			collector.Describe(fieldDescs)
			close(fieldDescs)
		}()
		for desc := range fieldDescs {
			parts, err := DescPartsOf(desc)
			require.NoError(t, err)
			require.True(t, registered[parts.Name], "%s (%s) is not on the registry the manager was given", field.Name, parts.Name)
		}
		checked++
	}
	require.Positive(t, checked, "the manager holds collectors")
	t.Logf("%d collectors checked", checked)
}
