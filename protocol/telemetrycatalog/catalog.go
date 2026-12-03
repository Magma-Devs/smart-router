// Package telemetrycatalog describes what a smart-router release exposes to its readers: every metric
// family it registers, every declared log event and its fields, and every error code. The catalog is
// built from the code (cmd/telemetrycatalog) and published with each release, so a reader picks the
// catalog of the version a router reports in smartrouter_build_info.
package telemetrycatalog

// SchemaVersion is the version of the catalog file's own shape. It changes only when a reader of an
// older shape would misread the new one.
const SchemaVersion = 1

// Catalog is the published file.
type Catalog struct {
	SchemaVersion int         `json:"schema_version"`
	Metrics       []Metric    `json:"metrics"`
	Events        []Event     `json:"events"`
	ErrorCodes    []ErrorCode `json:"error_codes"`
}

// Metric is one registered metric family.
type Metric struct {
	Name string `json:"name"`
	// Type is counter, gauge, histogram or summary.
	Type string `json:"type"`
	Help string `json:"help"`
	// Labels are the family's variable labels, in registration order.
	Labels []string `json:"labels"`
	// ConstLabels are labels every series of the family carries with one fixed value.
	ConstLabels map[string]string `json:"const_labels,omitempty"`
	// Unit is read off the name's suffix (seconds, milliseconds, bytes); "" when the name names none.
	Unit string `json:"unit"`
	// Component is the process that serves the family: router (smartrouter rpcsmartrouter) or cache
	// (smartrouter cache).
	Component string `json:"component"`
}

// Event is one declared log event: a line a reader selects by its event field and parses by its
// fields, never by its message text.
type Event struct {
	Name string `json:"name"`
	// Schema is the event's own schema number, written on every line.
	Schema int `json:"schema"`
	// Level is the level the line is written at whatever --log-level says.
	Level string `json:"level"`
	// Contract is the repository document that defines the event's fields.
	Contract string  `json:"contract"`
	Fields   []Field `json:"fields"`
}

// Field is one field of an event, or of an object inside an array field.
type Field struct {
	Name string `json:"name"`
	// Type is string, number, boolean, array or object, as the line's JSON carries it.
	Type string `json:"type"`
	// Always is true for a field every line carries, false for one written only when it applies.
	Always bool `json:"always"`
	// Items are the fields of each object in an array field.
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
