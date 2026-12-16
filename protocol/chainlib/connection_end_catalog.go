package chainlib

import (
	"fmt"
	"time"

	"github.com/gofiber/websocket/v2"
	zerolog "github.com/rs/zerolog"

	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
)

// ConnectionEndContract is the document that defines connection_end's fields.
const ConnectionEndContract = "docs/CONNECTION-END-EVENT.md"

// ConnectionEndCatalogEvent describes connection_end for the telemetry catalog, read off the
// event's own marshaller: one event with every field it can write, one with only the fields it
// always writes. A field it writes under a new condition has to be set in the full event as well;
// TestEventCatalogs_MatchTheirContracts fails until it is, through the contract's Fields table.
func ConnectionEndCatalogEvent() (telemetrycatalog.Event, error) {
	full := &connectionEnd{
		connection: "1", customer: "c", chain: "ETH1", apiInterface: "jsonrpc",
		closeReason: connectionCloseClient, closeCode: websocket.CloseNormalClosure, duration: time.Second,
		frames: 1, rateLimited: 1, subscriptions: 1, pushes: 1,
	}
	fields, err := telemetrycatalog.MarshalledFields(full, &connectionEnd{})
	if err != nil {
		return telemetrycatalog.Event{}, fmt.Errorf("connection_end: %w", err)
	}
	return telemetrycatalog.Event{
		Name:     connectionEndEvent,
		Schema:   connectionEndSchema,
		Level:    zerolog.InfoLevel.String(),
		Contract: ConnectionEndContract,
		Fields:   fields,
	}, nil
}
