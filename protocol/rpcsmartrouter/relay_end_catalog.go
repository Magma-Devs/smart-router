package rpcsmartrouter

import (
	"fmt"
	"time"

	zerolog "github.com/rs/zerolog"

	"github.com/magma-Devs/smart-router/protocol/common"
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
	fields, err := telemetrycatalog.MarshalledFields(full, least)
	if err != nil {
		return telemetrycatalog.Event{}, fmt.Errorf("relay_end: %w", err)
	}
	if full.crossValidation == nil {
		return telemetrycatalog.Event{}, fmt.Errorf("relay_end: fullRelayEnd sets no cross_validation")
	}
	if full.cache == nil {
		return telemetrycatalog.Event{}, fmt.Errorf("relay_end: fullRelayEnd sets no cache")
	}
	if full.merge == nil {
		return telemetrycatalog.Event{}, fmt.Errorf("relay_end: fullRelayEnd sets no merge")
	}
	skip := relayEndSkip(full.skipped[0])
	for _, inner := range []struct {
		field       string
		full, least zerolog.LogObjectMarshaler
	}{
		{"attempts", &full.attempts[0], &relayEndAttempt{}},
		{"skipped", skip, skip},
		{"cross_validation", full.crossValidation, &relayEndCrossValidation{}},
		{"cache", full.cache, &relayEndCache{lookup: relayEndCacheNoLookup}},
		{"merge", full.merge, &relayEndMerge{}},
	} {
		items, err := telemetrycatalog.MarshalledFields(inner.full, inner.least)
		if err == nil {
			err = telemetrycatalog.SetItems(fields, inner.field, items)
		}
		if err != nil {
			return telemetrycatalog.Event{}, fmt.Errorf("relay_end %s: %w", inner.field, err)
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
		requestBytes: 1, replyBytes: 1, requestedBlock: 1, seenBlock: 1, servedBlock: 1,
		txHash: "0x1", txStatus: "failure", txError: "e", txCode: &txCode, txCodespace: "sdk", txLog: "l",
		writeOutcome: "unknown",
		skipped:      relayEndSkips{routersession.ConsistencySkip{Provider: "p", Lag: 1, Threshold: 1, Batch: 0}},
		attempts: relayEndAttempts{{
			upstream: "p", outcome: attemptOutcomeNodeError, errorCode: "E", message: "m",
			nodeCode: -32000, grpcStatus: 3, writeOutcome: "rejected", nodeStatus: 503, nodeReason: "r", responseHash: "h", latency: time.Second,
			sent: true, batch: 0, sentAfter: time.Millisecond, staleFallback: true, part: "write",
		}},
		crossValidation: &relayEndCrossValidation{agreementThreshold: 2, maxParticipants: 3, minGroups: 1, groups: []string{"g"}, compareField: "result.hash", asked: 3, answers: 2, mostAgreeing: 1, contained: true, reason: "no-agreement"},
		cache:           &relayEndCache{lookup: relayEndCacheBypassed, bypass: "b", key: "00000000000000ff", keyKind: "k", spellingKey: "00000000000000fe", inFlight: true, age: time.Second, hasAge: true, write: relayEndCacheWriteSkipped, writeSkip: "s"},
		merge:           &relayEndMerge{layer: common.CacheMergeLayerPod, ending: common.CacheMergeServed, wait: time.Second, leader: "1"},
	}
}
