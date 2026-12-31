package rpcsmartrouter

import (
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
	"github.com/magma-Devs/smart-router/utils"
)

// ProviderReverifiedCatalogEvent describes provider_reverified for the telemetry catalog, from the
// four calls in applyReverification that write it: the declared fields, tier, outcome and provider
// as reverifyLifecycleAttrs writes them, then each call's own. kept and demoted are WARN lines that
// pass the failure as their error. TestProviderReverifiedCatalog_MatchesTheLinesWritten holds them
// to the lines the router writes.
func ProviderReverifiedCatalogEvent() (telemetrycatalog.Event, error) {
	line := func(severity uint, outcome string, err bool, own ...string) telemetrycatalog.FormatEventLine {
		return telemetrycatalog.FormatEventLine{
			Severity:   severity,
			Err:        err,
			Attributes: append(reverifyLifecycleAttrs(nil, "", reverifyTierStatic, outcome), telemetrycatalog.Attributes(own...)...),
		}
	}
	return telemetrycatalog.DescribeFormatEvent(routersession.EventProviderReverified, routersession.ProviderLifecycleContract,
		line(utils.LOG_INFO, reverifyOutcomeRecovered, false),
		line(utils.LOG_INFO, reverifyOutcomeRebuilt, false),
		line(utils.LOG_WARN, reverifyOutcomeKept, true, "consecutiveFailures", "demoteAfter"),
		line(utils.LOG_WARN, reverifyOutcomeDemoted, true, "consecutiveFailures", "servedOnlyHeldURLs"),
	)
}
