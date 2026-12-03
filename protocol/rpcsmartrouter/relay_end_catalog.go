package rpcsmartrouter

import (
	"bytes"
	"fmt"
	"time"

	zerolog "github.com/rs/zerolog"

	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// RelayEndContract is the document that defines relay_end's fields.
const RelayEndContract = "docs/RELAY-END-EVENT.md"

// RelayEndCatalogEvent describes relay_end for the telemetry catalog, read off the event's own
// marshallers: one event with every field they can write, one with only the fields they always write.
// A field a marshaller writes under a new condition has to be set in fullRelayEnd as well;
// TestRelayEndCatalog_MatchesTheContract fails until it is, through the contract's Fields table.
func RelayEndCatalogEvent() (telemetrycatalog.Event, error) {
	full, least := fullRelayEnd(), &relayEnd{replyBytes: -1, requestedBlock: spectypes.NOT_APPLICABLE, outcome: relayOutcomeOK}
	fields, err := telemetrycatalog.ObjectFields(marshalForCatalog(full), marshalForCatalog(least))
	if err != nil {
		return telemetrycatalog.Event{}, fmt.Errorf("relay_end: %w", err)
	}
	attemptFields, err := telemetrycatalog.ObjectFields(marshalForCatalog(&full.attempts[0]), marshalForCatalog(&relayEndAttempt{}))
	if err != nil {
		return telemetrycatalog.Event{}, fmt.Errorf("relay_end attempts: %w", err)
	}
	skip := relayEndSkip(full.skipped[0])
	skipFields, err := telemetrycatalog.ObjectFields(marshalForCatalog(skip), marshalForCatalog(skip))
	if err != nil {
		return telemetrycatalog.Event{}, fmt.Errorf("relay_end skipped: %w", err)
	}
	for i := range fields {
		switch fields[i].Name {
		case "attempts":
			fields[i].Items = attemptFields
		case "skipped":
			fields[i].Items = skipFields
		}
	}
	return telemetrycatalog.Event{
		Name:     relayEndEvent,
		Schema:   relayEndSchema,
		Level:    zerolog.InfoLevel.String(),
		Contract: RelayEndContract,
		Fields:   fields,
	}, nil
}

// fullRelayEnd sets every field relay_end's marshallers write only when it applies.
func fullRelayEnd() *relayEnd {
	txCode := uint32(5)
	return &relayEnd{
		guid: "1", connection: "2", customer: "c", requestID: "r", taskID: "t", txID: "x",
		chain: "ETH1", stateful: true, method: "eth_sendRawTransaction", apiInterface: "jsonrpc",
		selection: "stateful", outcome: relayOutcomeNodeError, stopReason: "Stateful", status: 200,
		errorCode: "E", errorText: "e", latency: time.Second,
		requestBytes: 1, replyBytes: 1, requestedBlock: 1, seenBlock: 1,
		txHash: "0x1", txStatus: "failure", txError: "e", txCode: &txCode, txCodespace: "sdk", txLog: "l",
		skipped: relayEndSkips{routersession.ConsistencySkip{Provider: "p", Lag: 1, Threshold: 1, Batch: 0}},
		attempts: relayEndAttempts{{
			upstream: "p", outcome: attemptOutcomeNodeError, errorCode: "E", message: "m",
			nodeCode: -32000, grpcStatus: 3, writeOutcome: "rejected", latency: time.Second,
			sent: true, batch: 0, sentAfter: time.Millisecond, staleFallback: true,
		}},
	}
}

// marshalForCatalog is object's marshaller output alone: a logger with no level, time or message.
func marshalForCatalog(object zerolog.LogObjectMarshaler) []byte {
	var line bytes.Buffer
	logger := zerolog.New(&line)
	logger.Log().EmbedObject(object).Send()
	return line.Bytes()
}
