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

// contractRow is one row of a field table in docs/RELAY-END-EVENT.md.
type contractRow struct {
	name, kind, present, value string
}

// contractTable reads the field table under heading: its rows' name, type and, where the table has
// one, Present column.
func contractTable(t *testing.T, document, heading string) []contractRow {
	t.Helper()
	start := strings.Index(document, "\n"+heading+"\n")
	require.GreaterOrEqual(t, start, 0, "no %q section", heading)
	section := document[start+len(heading)+2:]
	if end := strings.Index(section, "\n## "); end >= 0 {
		section = section[:end]
	}
	row := regexp.MustCompile("(?m)^\\| `([^`]+)` \\| ([a-z]+) \\|(.*)$")
	var rows []contractRow
	for _, match := range row.FindAllStringSubmatch(section, -1) {
		cells := strings.Split(match[3], " | ")
		parsed := contractRow{name: match[1], kind: match[2], value: match[3]}
		if len(cells) > 1 {
			parsed.present = strings.TrimSpace(cells[0])
		}
		rows = append(rows, parsed)
	}
	require.NotEmpty(t, rows, "no field rows under %q", heading)
	return rows
}

// The catalog's relay_end is the contract's: the same fields in the same order, of the same JSON
// types, always present exactly where the contract says "always". A field the marshaller writes
// that the contract does not list fails here, and so does a contract field the catalog's full event
// does not set.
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
