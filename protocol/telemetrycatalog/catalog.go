// Package telemetrycatalog describes what a smart-router release exposes to its readers: every metric
// family it registers, every declared log event it writes with its fields (through utils.LogEvent,
// and the narrative lines utils.FormatEvent declares), and every error code. The catalog is built from the code (cmd/telemetrycatalog) and published with each
// release, so a reader picks the catalog of the version a router reports in smartrouter_build_info.
package telemetrycatalog

// SchemaVersion is the version of the catalog file's own shape. It changes only when a reader of an
// older shape would misread the new one.
const SchemaVersion = 1

// Unstamped are Version and Commit of a catalog generated outside a release: the values a binary
// built without the release's -ldflags stamp reports.
const (
	UnstampedVersion = "dev"
	UnstampedCommit  = "none"
)

// Catalog is the published file.
type Catalog struct {
	SchemaVersion int `json:"schema_version"`
	// Version and Commit are the build the catalog describes, from the -ldflags stamp the release
	// sets (version.Version, version.Commit), as smartrouter_build_info reports them. The
	// committed file is unstamped (UnstampedVersion, UnstampedCommit); the release stamps the copy
	// it attaches.
	Version    string      `json:"version"`
	Commit     string      `json:"commit"`
	Metrics    []Metric    `json:"metrics"`
	Events     []Event     `json:"events"`
	ErrorCodes []ErrorCode `json:"error_codes"`
}

// Metric is one metric family as one process registers it: a family both processes register has a
// row for each.
type Metric struct {
	Name string `json:"name"`
	// Type is counter, gauge, histogram or summary.
	Type string `json:"type"`
	Help string `json:"help"`
	// Labels are the family's variable labels, in registration order.
	Labels []string `json:"labels"`
	// ConstLabels are labels every series of the family carries with one fixed value.
	ConstLabels map[string]string `json:"const_labels,omitempty"`
	// Unit is what the value is measured in (metrics.Units); "" when it has none.
	Unit string `json:"unit"`
	// Unitless is why the value has no unit (metrics.UnitlessReasons); "" when Unit is set.
	Unitless string `json:"unitless"`
	// Component is the process that serves the family: router (smartrouter rpcsmartrouter) or cache
	// (smartrouter cache).
	Component string `json:"component"`
	// Requires names the setting without which the process does not register the family; "" for a
	// family the process registers whenever it serves metrics.
	Requires string `json:"requires"`
	// Notes is reading guidance for the family. The generator leaves it empty.
	Notes string `json:"notes"`
}

// Event is one declared log event: a line a reader selects by its event field and parses by its
// fields, never by its message text. The router writes one with utils.LogEvent, whose line is the
// event's fields alone, or with utils.FormatEvent, a narrative line that also declares the event:
// its message and its attributes, each a string, stay what text readers match.
type Event struct {
	Name string `json:"name"`
	// Schema is the event's own schema number, written on every line.
	Schema int `json:"schema"`
	// Level is the level the line is written at whatever --log-level says: info for utils.LogEvent.
	// An event whose calls write it at more than one level names each, lowest first, joined by "|"
	// (info|warn), as a level regex reads them.
	Level string `json:"level"`
	// Contract is the repository document that defines the event's fields.
	Contract string  `json:"contract"`
	Fields   []Field `json:"fields"`
	// Calls is the number of calls DescribeFormatEvent described the event from, 0 for an event
	// utils.LogEvent writes. It is not in the file: TestCatalogNamesEveryDeclaredEvent holds it to
	// the number of utils.FormatEvent calls that write the event.
	Calls int `json:"-"`
}

// Field is one field of an event, of an object field, or of an object inside an array field.
type Field struct {
	Name string `json:"name"`
	// Type is string, number, boolean, array or object, as the line's JSON carries it.
	Type string `json:"type"`
	// Always is true for a field every line carries, false for one written only when it applies.
	Always bool `json:"always"`
	// Items are the fields of an object field, or of each object in an array field of objects. An
	// object keyed by names the build does not fix (config_effective's flags) has none.
	Items []Field `json:"items,omitempty"`
}

// ErrorCode is one entry of the router's error registry: the error_name label of
// smartrouter_errors_total and the error_code of relay_end.
type ErrorCode struct {
	Code        uint32 `json:"code"`
	Name        string `json:"name"`
	Category    string `json:"category"`
	SubCategory string `json:"sub_category"`
	Retryable   bool   `json:"retryable"`
	Description string `json:"description"`
}
