package rpcsmartrouter

import (
	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
	"github.com/magma-Devs/smart-router/utils"
)

// RefusalPathContract is the document that defines the refusal path and its access_refused event.
const RefusalPathContract = "docs/REFUSAL-PATH.md"

// AccessRefusedCatalogEvent describes access_refused for the telemetry catalog, from the two calls in
// refusalPath.writeEvent that write it: a client's refusal, which adds the method, and every other.
// TestAccessRefusedCatalog_MatchesTheLinesWritten holds them to the lines the router writes.
func AccessRefusedCatalogEvent() (telemetrycatalog.Event, error) {
	line := func(own ...string) telemetrycatalog.FormatEventLine {
		return telemetrycatalog.FormatEventLine{
			Severity:   utils.LOG_INFO,
			Attributes: append(accessRefusedAttrs("", "", "", "", "", "", "", "", ""), telemetrycatalog.Attributes(own...)...),
		}
	}
	return telemetrycatalog.DescribeFormatEvent(EventAccessRefused, RefusalPathContract, line("method"), line())
}
