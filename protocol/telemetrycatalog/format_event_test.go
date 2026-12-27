package telemetrycatalog

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/utils"
)

// FormatEventFields is the line utils.FormatEvent writes, less the logger's level, time and message:
// the same fields, in the same order, of the same JSON types. A utils.JSONBool is a boolean in both;
// a plain bool stays a string.
func TestFormatEventFields_AsFormatEventWritesThem(t *testing.T) {
	declared := utils.DeclaredEvent{Name: "catalog_test_event", Schema: 3}
	attributes := []utils.Attribute{utils.LogAttr("upstream", "node-a"), utils.LogAttr("count", 2), utils.LogAttr("ok", true), utils.LogAttr("probe", utils.JSONBool(true))}

	utils.EnableDebugLogBuffer(100)
	t.Cleanup(utils.DisableDebugLogBuffer)
	utils.ClearDebugLogBuffer()
	_ = utils.FormatEvent(utils.LOG_WARN, declared, "catalog test line", errors.New("boom"), attributes...)

	var written []byte
	for _, line := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 100) {
		if bytes.Contains(line, []byte(`"event":"catalog_test_event"`)) {
			written = line
		}
	}
	require.NotNil(t, written, "FormatEvent wrote the line")
	writtenFields, err := ObjectFields(written, written)
	require.NoError(t, err)
	var fieldsOnly []Field
	for _, field := range writtenFields {
		if field.Name != "level" && field.Name != "time" && field.Name != "message" {
			fieldsOnly = append(fieldsOnly, field)
		}
	}

	described := FormatEventFields(declared, FormatEventLine{Severity: utils.LOG_WARN, Err: true, Attributes: append(Attributes("upstream", "count", "ok"), utils.LogAttr("probe", utils.JSONBool(false)))})
	describedFields, err := ObjectFields(described, described)
	require.NoError(t, err)
	require.Equal(t, fieldsOnly, describedFields)
	types := map[string]string{}
	for _, field := range describedFields {
		types[field.Name] = field.Type
	}
	require.Equal(t, "string", types["ok"], "a plain bool is written as a string")
	require.Equal(t, "boolean", types["probe"], "a utils.JSONBool is written as a boolean")
}

// An event several calls write has the fields of all of them: always present where every call
// writes the field, in the calls' order, at each level a call writes it at.
func TestDescribeFormatEvent_MergesItsCalls(t *testing.T) {
	declared := utils.DeclaredEvent{Name: "e", Schema: 1}
	event, err := DescribeFormatEvent(declared, "docs/E.md",
		FormatEventLine{Severity: utils.LOG_INFO, Attributes: Attributes("a", "b")},
		FormatEventLine{Severity: utils.LOG_WARN, Err: true, Attributes: Attributes("a", "b", "c")},
		FormatEventLine{Severity: utils.LOG_WARN, Err: true, Attributes: Attributes("a", "d", "b")},
	)
	require.NoError(t, err)
	require.Equal(t, Event{Name: "e", Schema: 1, Level: "info|warn", Contract: "docs/E.md", Calls: 3, Fields: []Field{
		{Name: "event", Type: "string", Always: true},
		{Name: "schema", Type: "number", Always: true},
		{Name: "error", Type: "string"},
		{Name: "a", Type: "string", Always: true},
		{Name: "d", Type: "string"},
		{Name: "b", Type: "string", Always: true},
		{Name: "c", Type: "string"},
	}}, event)

	_, err = DescribeFormatEvent(declared, "docs/E.md", FormatEventLine{Severity: utils.LOG_ERROR})
	require.Error(t, err, "FormatEvent writes a declared event at INFO or WARN only")
	_, err = DescribeFormatEvent(declared, "docs/E.md")
	require.Error(t, err, "an event no call writes")
}

// LinesFields refuses a field two calls write with different JSON types.
func TestLinesFields_RefusesTwoTypes(t *testing.T) {
	_, err := LinesFields([]byte(`{"a":"x"}`), []byte(`{"a":1}`))
	require.Error(t, err)
}

// MatchLine holds a written line to the event's row: its level, its fields among the row's, in their
// order and types, and every always-present field.
func TestMatchLine(t *testing.T) {
	event := Event{Name: "e", Level: "info|warn", Fields: []Field{
		{Name: "event", Type: "string", Always: true},
		{Name: "n", Type: "number"},
		{Name: "s", Type: "string", Always: true},
	}}
	require.NoError(t, MatchLine(event, []byte(`{"level":"warn","event":"e","n":1,"s":"x","time":1,"message":"m"}`)))
	require.NoError(t, MatchLine(event, []byte(`{"level":"info","event":"e","s":"x"}`)))

	for name, line := range map[string]string{
		"another level":         `{"level":"error","event":"e","s":"x"}`,
		"a field it lacks":      `{"level":"info","event":"e","s":"x","x":"y"}`,
		"out of order":          `{"level":"info","event":"e","s":"x","n":1}`,
		"another type":          `{"level":"info","event":"e","n":"1","s":"x"}`,
		"without an always one": `{"level":"info","event":"e","n":1}`,
	} {
		require.Error(t, MatchLine(event, []byte(line)), name)
	}
}
