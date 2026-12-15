package rpcsmartrouter

import (
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
)

// Each declared event's catalog entry is its contract's: at INFO, under the contract's schema, the
// "## Fields" table's fields in the marshaller's order and JSON types, always present exactly where
// a Present column says "always". The objects of an array are held to the table named for them, or,
// where the contract describes them in the array's own row, to the names that row gives. A field a
// marshaller writes that the contract does not list fails here, and so does a contract field the
// event's full instance does not set.
func TestEventCatalogs_MatchTheirContracts(t *testing.T) {
	for _, c := range []struct {
		name     string
		describe func() (telemetrycatalog.Event, error)
		// tables are the contract's tables of the objects inside an array field, by the field's path.
		tables map[string]string
	}{
		{"config_effective", ConfigEffectiveCatalogEvent, map[string]string{
			"providers":              "### providers[]",
			"providers.urls":         "### providers[].urls[]",
			"providers.urls.derived": "### providers[].urls[].derived[]",
		}},
		{"connection_end", chainlib.ConnectionEndCatalogEvent, nil},
		{"router_shutdown", RouterShutdownCatalogEvent, nil},
		{"subscription_end", SubscriptionEndCatalogEvent, nil},
		{"verification_end", VerificationEndCatalogEvent, map[string]string{
			"providers":        "### providers[]",
			"providers.checks": "### providers[].checks[]",
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			event, err := c.describe()
			require.NoError(t, err)
			require.Equal(t, c.name, event.Name)
			require.Equal(t, "info", event.Level)

			raw, err := os.ReadFile("../../" + event.Contract)
			require.NoError(t, err)
			document := string(raw)
			require.Contains(t, document, "`\"event\":\""+c.name+"\"`")
			require.Contains(t, document, "contract for `schema` "+strconv.Itoa(event.Schema))

			held := map[string]bool{}
			var hold func(path string, fields []telemetrycatalog.Field, rows []contractRow)
			hold = func(path string, fields []telemetrycatalog.Field, rows []contractRow) {
				where := c.name
				if path != "" {
					where += " " + path
				}
				requireFieldsMatchTable(t, where, fields, rows)
				for i, field := range fields {
					if len(field.Items) == 0 {
						continue
					}
					inner := strings.TrimPrefix(path+"."+field.Name, ".")
					if heading, ok := c.tables[inner]; ok {
						held[inner] = true
						hold(inner, field.Items, contractTable(t, document, heading))
						continue
					}
					for _, item := range field.Items {
						require.Contains(t, rows[i].value, `"`+item.Name+`"`, "%s: the contract's %s row names %s", where, field.Name, item.Name)
					}
				}
			}
			hold("", event.Fields, contractTable(t, document, "## Fields"))
			for path := range c.tables {
				require.True(t, held[path], "the catalog's %s lists no fields inside %s", c.name, path)
			}
		})
	}
}
