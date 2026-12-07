package rpcsmartrouter

import (
	"fmt"

	zerolog "github.com/rs/zerolog"

	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
)

// ConfigEffectiveContract is the document that defines config_effective's fields.
const ConfigEffectiveContract = "docs/CONFIG-EFFECTIVE-EVENT.md"

// ConfigEffectiveCatalogEvent describes config_effective for the telemetry catalog, read off the
// event's own marshallers: every field of the event, of a provider, of a url and of a derived url
// is written on every line. flags and withheld are objects keyed by flag name, so the catalog
// lists no fields inside them. TestEventCatalogs_MatchTheirContracts holds each list to the contract.
func ConfigEffectiveCatalogEvent() (telemetrycatalog.Event, error) {
	derived := &configDerivedURL{fingerprint: "00000000", internalPath: "/p"}
	url := &configURL{
		fingerprint: "00000000", scheme: "https", addons: []string{"a"}, standaloneAddons: true,
		skipVerifications: []string{"v"}, methods: []string{"m"}, acceptEncoding: "gzip", timeoutMs: 1,
		derived: []configDerivedURL{*derived},
	}
	provider := &configProvider{id: "p", tier: configTierPrimary, chain: "ETH1", apiInterface: "jsonrpc", group: "g", urls: []configURL{*url}}
	full := &configEffective{version: "v", commit: "c", configFile: "f", providers: []configProvider{*provider}}

	derivedFields, err := telemetrycatalog.MarshalledFields(derived, &configDerivedURL{})
	if err != nil {
		return telemetrycatalog.Event{}, fmt.Errorf("config_effective derived: %w", err)
	}
	urlFields, err := telemetrycatalog.MarshalledFields(url, &configURL{})
	if err == nil {
		err = telemetrycatalog.SetItems(urlFields, "derived", derivedFields)
	}
	if err != nil {
		return telemetrycatalog.Event{}, fmt.Errorf("config_effective urls: %w", err)
	}
	providerFields, err := telemetrycatalog.MarshalledFields(provider, &configProvider{})
	if err == nil {
		err = telemetrycatalog.SetItems(providerFields, "urls", urlFields)
	}
	if err != nil {
		return telemetrycatalog.Event{}, fmt.Errorf("config_effective providers: %w", err)
	}
	fields, err := telemetrycatalog.MarshalledFields(full, &configEffective{})
	if err == nil {
		err = telemetrycatalog.SetItems(fields, "providers", providerFields)
	}
	if err != nil {
		return telemetrycatalog.Event{}, fmt.Errorf("config_effective: %w", err)
	}
	return telemetrycatalog.Event{
		Name:     configEffectiveEvent,
		Schema:   configEffectiveSchema,
		Level:    zerolog.InfoLevel.String(),
		Contract: ConfigEffectiveContract,
		Fields:   fields,
	}, nil
}
