package rpcsmartrouter

import (
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
)

// contractRow is one row of a field table in an event's contract document.
type contractRow struct {
	name, kind, value string
	// present is the row's Present cell; hasPresent is false for a table without that column.
	present    string
	hasPresent bool
}

var (
	contractHeading = regexp.MustCompile(`\n#{1,6} `)
	// A row's type is one word, or "array of strings", "array of objects": an array in the line's JSON.
	contractFieldRow = regexp.MustCompile("(?m)^\\| `([^`]+)` \\| ([a-z]+)(?: of [a-z]+)? \\|(.*)$")
)

// contractTable reads the field table under heading, up to the next heading of any level: its rows'
// name, JSON type and, where the table has one, Present column.
func contractTable(t *testing.T, document, heading string) []contractRow {
	t.Helper()
	start := strings.Index(document, "\n"+heading+"\n")
	require.GreaterOrEqual(t, start, 0, "no %q section", heading)
	section := document[start+len(heading)+1:]
	if end := contractHeading.FindStringIndex(section); end != nil {
		section = section[:end[0]]
	}
	hasPresent := strings.Contains(section, "| Type | Present |")
	var rows []contractRow
	for _, match := range contractFieldRow.FindAllStringSubmatch(section, -1) {
		parsed := contractRow{name: match[1], kind: match[2], value: match[3], hasPresent: hasPresent}
		if hasPresent {
			parsed.present = strings.TrimSpace(strings.SplitN(match[3], " | ", 2)[0])
		}
		rows = append(rows, parsed)
	}
	require.NotEmpty(t, rows, "no field rows under %q", heading)
	return rows
}

// requireFieldsMatchTable holds fields to a contract table: the same names in the same order, of
// the same JSON types, and, where the table has a Present column, always exactly where it says
// "always".
func requireFieldsMatchTable(t *testing.T, where string, fields []telemetrycatalog.Field, rows []contractRow) {
	t.Helper()
	var names, contractNames []string
	for _, field := range fields {
		names = append(names, field.Name)
	}
	for _, row := range rows {
		contractNames = append(contractNames, row.name)
		field := fieldNamed(fields, row.name)
		require.NotNil(t, field, "%s: the contract lists %s; set it in the event's full instance", where, row.name)
		require.Equal(t, row.kind, field.Type, "%s: %s", where, row.name)
		if row.hasPresent {
			require.Equal(t, row.present == "always", field.Always, "%s: %s: the contract says present %q", where, row.name, row.present)
		}
	}
	require.Equal(t, contractNames, names, "%s: the catalog's fields are the contract's, in the marshaller's order", where)
}

// The catalog's relay_end is the contract's: the same fields in the same order, of the same JSON
// types, always present exactly where the contract says "always". A field the marshaller writes
// that the contract does not list fails here, and so does a contract field the catalog's full event
// does not set. The fields inside cross_validation, cache and merge are held to the contract's tables
// of them.
func TestRelayEndCatalog_MatchesTheContract(t *testing.T) {
	event, err := RelayEndCatalogEvent()
	require.NoError(t, err)
	require.Equal(t, "relay_end", event.Name)
	require.Equal(t, relayEndSchema, event.Schema)
	require.Equal(t, "info", event.Level)

	raw, err := os.ReadFile("../../" + RelayEndContract)
	require.NoError(t, err)
	document := string(raw)
	require.Contains(t, document, "contract for `schema` "+strconv.Itoa(relayEndSchema))

	var attempts, skipped *telemetrycatalog.Field
	var names []string
	for i := range event.Fields {
		names = append(names, event.Fields[i].Name)
		switch event.Fields[i].Name {
		case "attempts":
			attempts = &event.Fields[i]
		case "skipped":
			skipped = &event.Fields[i]
		}
	}
	var contractNames []string
	for _, row := range contractTable(t, document, "## Fields") {
		contractNames = append(contractNames, row.name)
		field := fieldNamed(event.Fields, row.name)
		require.NotNil(t, field, "the contract lists %s; set it in fullRelayEnd", row.name)
		require.Equal(t, row.kind, field.Type, row.name)
		require.Equal(t, row.present == "always", field.Always, "%s: the contract says present %q", row.name, row.present)
	}
	require.Equal(t, contractNames, names, "the catalog's fields are the contract's, in the marshaller's order")

	require.NotNil(t, attempts)
	var attemptNames, contractAttemptNames []string
	for _, item := range attempts.Items {
		attemptNames = append(attemptNames, item.Name)
	}
	for _, row := range contractTable(t, document, "## attempts") {
		contractAttemptNames = append(contractAttemptNames, row.name)
		item := fieldNamed(attempts.Items, row.name)
		require.NotNil(t, item, "the contract lists attempts[].%s; set it in fullRelayEnd", row.name)
		require.Equal(t, row.kind, item.Type, "attempts[].%s", row.name)
	}
	require.Equal(t, contractAttemptNames, attemptNames)

	crossValidation := fieldNamed(event.Fields, "cross_validation")
	require.NotNil(t, crossValidation)
	requireFieldsMatchTable(t, "cross_validation", crossValidation.Items, contractTable(t, document, "## cross_validation"))

	cache := fieldNamed(event.Fields, "cache")
	require.NotNil(t, cache)
	requireFieldsMatchTable(t, "cache", cache.Items, contractTable(t, document, "## cache"))

	merge := fieldNamed(event.Fields, "merge")
	require.NotNil(t, merge)
	requireFieldsMatchTable(t, "merge", merge.Items, contractTable(t, document, "## merge"))

	require.NotNil(t, skipped)
	skippedRow := contractTable(t, document, "## Fields")
	for _, row := range skippedRow {
		if row.name != "skipped" {
			continue
		}
		for _, item := range skipped.Items {
			require.Contains(t, row.value, "`"+item.Name+"`", "the contract's skipped row names skipped[].%s", item.Name)
		}
	}
}

func fieldNamed(fields []telemetrycatalog.Field, name string) *telemetrycatalog.Field {
	for i := range fields {
		if fields[i].Name == name {
			return &fields[i]
		}
	}
	return nil
}
