package routersession

import (
	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
	"github.com/magma-Devs/smart-router/utils"
)

// ProviderLifecycleContract is the document that defines the provider lifecycle events.
const ProviderLifecycleContract = "docs/PROVIDER-LIFECYCLE-EVENTS.md"

// lifecycleCatalogLine is one call that writes a provider lifecycle event: its severity, and the
// keys of the attributes it passes after the declared ones (lifecycleAttrs), in order.
type lifecycleCatalogLine struct {
	severity uint
	own      []string
}

// lifecycleCatalogLines are the calls in this package that write each provider lifecycle event.
// provider_reverified is the spec re-verifier's (rpcsmartrouter.ProviderReverifiedCatalogEvent).
// TestLifecycleEventsCatalog_MatchesTheLinesWritten holds each to the line the router writes, and
// TestProviderLifecycleCatalog_MatchesTheContract (cmd/telemetrycatalog) to the contract.
var lifecycleCatalogLines = map[string][]lifecycleCatalogLine{
	EventProviderBlocked.Name: {
		{utils.LOG_INFO, []string{"address", "block_reason", "detail", "reported", "scope", "blocked_count", "valid_remaining", "GUID"}},
	},
	EventProviderUnblocked.Name: {
		{utils.LOG_INFO, []string{"address", "released_by", "block_reason", "blocked_for", "scope", "blocked_count"}},
	},
	EventProviderReconnected.Name: {
		{utils.LOG_INFO, []string{"provider"}},
	},
	EventProviderEpochRelease.Name: {
		// The epoch pass's release of a provider never reported, and of one whose probe passed.
		{utils.LOG_INFO, []string{"route", "provider", "isBackup", "epoch", "GUID"}},
		{utils.LOG_INFO, []string{"route", "provider", "isBackup", "epoch", "GUID"}},
	},
	EventProviderPoolEmpty.Name: {
		{utils.LOG_WARN, []string{
			"reason", "repeat", "pairing_generation", "capable", "capable_blocked", "spec", "pairing_size",
			"valid", "blocked", "backup_pool", "last_pairing_update", "addon", "extensions", "GUID",
		}},
	},
}

// ProviderBlockedCatalogEvent describes provider_blocked for the telemetry catalog.
func ProviderBlockedCatalogEvent() (telemetrycatalog.Event, error) {
	return lifecycleCatalogEvent(EventProviderBlocked)
}

// ProviderUnblockedCatalogEvent describes provider_unblocked for the telemetry catalog.
func ProviderUnblockedCatalogEvent() (telemetrycatalog.Event, error) {
	return lifecycleCatalogEvent(EventProviderUnblocked)
}

// ProviderReconnectedCatalogEvent describes provider_reconnected for the telemetry catalog.
func ProviderReconnectedCatalogEvent() (telemetrycatalog.Event, error) {
	return lifecycleCatalogEvent(EventProviderReconnected)
}

// ProviderEpochReleaseCatalogEvent describes provider_epoch_release for the telemetry catalog.
func ProviderEpochReleaseCatalogEvent() (telemetrycatalog.Event, error) {
	return lifecycleCatalogEvent(EventProviderEpochRelease)
}

// ProviderPoolEmptyCatalogEvent describes provider_pool_empty for the telemetry catalog.
func ProviderPoolEmptyCatalogEvent() (telemetrycatalog.Event, error) {
	return lifecycleCatalogEvent(EventProviderPoolEmpty)
}

// lifecycleCatalogEvent describes a provider lifecycle event this package writes, from its calls in
// lifecycleCatalogLines: the declared event's name and schema, the declared fields LifecycleAttrs
// writes, then each call's own, as utils.FormatEvent writes them
// (telemetrycatalog.DescribeFormatEvent).
func lifecycleCatalogEvent(declared utils.DeclaredEvent) (telemetrycatalog.Event, error) {
	calls := lifecycleCatalogLines[declared.Name]
	lines := make([]telemetrycatalog.FormatEventLine, 0, len(calls))
	for _, line := range calls {
		lines = append(lines, telemetrycatalog.FormatEventLine{
			Severity:   line.severity,
			Attributes: append(LifecycleAttrs("", "", ""), telemetrycatalog.Attributes(line.own...)...),
		})
	}
	return telemetrycatalog.DescribeFormatEvent(declared, ProviderLifecycleContract, lines...)
}
