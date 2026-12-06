package rpcsmartrouter

import (
	"fmt"
	"time"

	zerolog "github.com/rs/zerolog"

	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
)

// RouterShutdownContract is the document that defines router_shutdown's fields.
const RouterShutdownContract = "docs/ROUTER-SHUTDOWN-EVENT.md"

// RouterShutdownCatalogEvent describes router_shutdown for the telemetry catalog, read off the
// event's own marshaller: one event with every field it can write, one with only the fields it
// always writes. The full event sets signal and panic_type together, which no line carries: it
// lists fields, not a stop. TestEventCatalogs_MatchTheirContracts holds it to the contract.
func RouterShutdownCatalogEvent() (telemetrycatalog.Event, error) {
	work := openWork{relays: 1, websockets: 1, subscriptions: 1}
	full := &routerShutdown{
		cause: routerShutdownSignal, signal: "SIGTERM", panicType: "string", exitCode: 1, uptime: time.Second,
		drain: &routerDrain{deadline: time.Second, completed: true, duration: time.Second, atStop: work, afterDrain: work},
	}
	fields, err := telemetrycatalog.MarshalledFields(full, &routerShutdown{})
	if err != nil {
		return telemetrycatalog.Event{}, fmt.Errorf("router_shutdown: %w", err)
	}
	return telemetrycatalog.Event{
		Name:     routerShutdownEvent,
		Schema:   routerShutdownSchema,
		Level:    zerolog.InfoLevel.String(),
		Contract: RouterShutdownContract,
		Fields:   fields,
	}, nil
}
