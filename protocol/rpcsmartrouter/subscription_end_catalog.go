package rpcsmartrouter

import (
	"fmt"
	"time"

	zerolog "github.com/rs/zerolog"

	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
)

// SubscriptionEndContract is the document that defines subscription_end's fields.
const SubscriptionEndContract = "docs/SUBSCRIPTION-END-EVENT.md"

// SubscriptionEndCatalogEvent describes subscription_end for the telemetry catalog, read off the
// event's own marshaller: one event with every field it can write, one with only the fields it
// always writes. A field it writes under a new condition has to be set in the full event as well;
// TestEventCatalogs_MatchTheirContracts fails until it is, through the contract's Fields table.
func SubscriptionEndCatalogEvent() (telemetrycatalog.Event, error) {
	full := &subscriptionEnd{
		guid: "1", connection: "2", customer: "c", chain: "ETH1", apiInterface: "jsonrpc",
		method: "eth_subscribe", upstream: "p", shared: true, endReason: subscriptionEndClientUnsubscribed,
		duration: time.Second, pushes: 1,
	}
	fields, err := telemetrycatalog.MarshalledFields(full, &subscriptionEnd{})
	if err != nil {
		return telemetrycatalog.Event{}, fmt.Errorf("subscription_end: %w", err)
	}
	return telemetrycatalog.Event{
		Name:     subscriptionEndEvent,
		Schema:   subscriptionEndSchema,
		Level:    zerolog.InfoLevel.String(),
		Contract: SubscriptionEndContract,
		Fields:   fields,
	}, nil
}
