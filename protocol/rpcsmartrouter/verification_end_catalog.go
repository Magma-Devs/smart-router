package rpcsmartrouter

import (
	"fmt"
	"time"

	zerolog "github.com/rs/zerolog"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
)

// VerificationEndContract is the document that defines verification_end's fields.
const VerificationEndContract = "docs/VERIFICATION-END-EVENT.md"

// VerificationEndCatalogEvent describes verification_end for the telemetry catalog, read off the
// event's own marshallers. Its full provider is a refused one and its full check a failed one, the
// only ones that carry every field; an admitted provider and a passed check carry the fields
// written always. TestEventCatalogs_MatchTheirContracts holds each list to the contract's tables.
func VerificationEndCatalogEvent() (telemetrycatalog.Event, error) {
	service := verificationEndService(chainlib.RefusedService{Service: "archive", Check: "pruning"})
	failed := verificationEndCheck{
		CheckVerdict: chainlib.CheckVerdict{CheckID: chainlib.CheckID{Name: "pruning", Addon: "a", Extension: "archive"}, Reason: "mismatch", Severity: "Fail"},
		failedURLs:   []string{"00000000"},
	}
	passed := verificationEndCheck{CheckVerdict: chainlib.CheckVerdict{Passed: true}}
	refused := &verificationEndProvider{
		id: "p", tier: "primary", verdict: providerVerdictRefused, refusedBy: "pruning", reason: "mismatch",
		duration: time.Second, urls: 1, refused: []string{"00000000"}, held: []string{"00000000"},
		services: []chainlib.RefusedService{chainlib.RefusedService(service)}, checks: []verificationEndCheck{failed},
	}
	full := &verificationEnd{
		chain: "ETH1", apiInterface: "jsonrpc", duration: time.Second, servingTier: "dark",
		primaryConfigured: 1, backupConfigured: 1, checksFailed: 1, providers: verificationEndProviders{refused},
	}

	fields, err := telemetrycatalog.MarshalledFields(full, &verificationEnd{})
	if err != nil {
		return telemetrycatalog.Event{}, fmt.Errorf("verification_end: %w", err)
	}
	providerFields, err := telemetrycatalog.MarshalledFields(refused, &verificationEndProvider{verdict: providerVerdictAdmitted})
	if err != nil {
		return telemetrycatalog.Event{}, fmt.Errorf("verification_end providers: %w", err)
	}
	for _, inner := range []struct {
		field       string
		full, least zerolog.LogObjectMarshaler
	}{
		{"services_refused", service, service},
		{"checks", failed, passed},
	} {
		items, err := telemetrycatalog.MarshalledFields(inner.full, inner.least)
		if err == nil {
			err = telemetrycatalog.SetItems(providerFields, inner.field, items)
		}
		if err != nil {
			return telemetrycatalog.Event{}, fmt.Errorf("verification_end providers %s: %w", inner.field, err)
		}
	}
	if err := telemetrycatalog.SetItems(fields, "providers", providerFields); err != nil {
		return telemetrycatalog.Event{}, fmt.Errorf("verification_end: %w", err)
	}
	return telemetrycatalog.Event{
		Name:     verificationEndEvent,
		Schema:   verificationEndSchema,
		Level:    zerolog.InfoLevel.String(),
		Contract: VerificationEndContract,
		Fields:   fields,
	}, nil
}
