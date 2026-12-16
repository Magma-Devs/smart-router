package telemetrycatalog

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	zerolog "github.com/rs/zerolog"

	"github.com/magma-Devs/smart-router/utils"
)

// FormatEventLine is one call that writes a declared event through utils.FormatEvent: the severity it
// passes, whether it passes an error, and the attributes it passes, in order. Only the attributes'
// keys are read, and whether a value is a utils.JSONBool.
type FormatEventLine struct {
	Severity   uint
	Err        bool
	Attributes []utils.Attribute
}

// Attributes are attributes with keys and no values, for a FormatEventLine whose call builds its own
// in place: the catalog reads only the keys (each one a string field).
func Attributes(keys ...string) []utils.Attribute {
	attributes := make([]utils.Attribute, 0, len(keys))
	for _, key := range keys {
		attributes = append(attributes, utils.LogAttr(key, ""))
	}
	return attributes
}

// formatEventLevels are the severities utils.FormatEvent writes a declared event at.
var formatEventLevels = map[uint]zerolog.Level{
	utils.LOG_INFO: zerolog.InfoLevel,
	utils.LOG_WARN: zerolog.WarnLevel,
}

// FormatEventLevel is the level a utils.FormatEvent line written at severity carries; false for a
// severity FormatEvent does not write declared events at.
func FormatEventLevel(severity uint) (string, bool) {
	level, ok := formatEventLevels[severity]
	if !ok {
		return "", false
	}
	return level.String(), true
}

// DescribeFormatEvent describes an event utils.FormatEvent writes, from each call that writes it. A
// field is the one every line carries, as FormatEvent writes it: event and schema, error when the
// call passes one, then each attribute as a string, or as a boolean when its value is a
// utils.JSONBool. A field only some calls write is not always
// present. Level names each level the calls write at, lowest first, joined by "|". lines holds one
// line per call in the code, two calls that pass the same attributes included.
func DescribeFormatEvent(declared utils.DeclaredEvent, contract string, lines ...FormatEventLine) (Event, error) {
	if len(lines) == 0 {
		return Event{}, fmt.Errorf("%s: no call writes it", declared.Name)
	}
	objects := make([][]byte, 0, len(lines))
	levels := map[zerolog.Level]bool{}
	for _, line := range lines {
		level, ok := formatEventLevels[line.Severity]
		if !ok {
			return Event{}, fmt.Errorf("%s: utils.FormatEvent writes no declared event at severity %d", declared.Name, line.Severity)
		}
		levels[level] = true
		objects = append(objects, FormatEventFields(declared, line))
	}
	fields, err := LinesFields(objects...)
	if err != nil {
		return Event{}, fmt.Errorf("%s: %w", declared.Name, err)
	}
	return Event{
		Name:     declared.Name,
		Schema:   declared.Schema,
		Level:    joinLevels(levels),
		Contract: contract,
		Fields:   fields,
		Calls:    len(lines),
	}, nil
}

func joinLevels(levels map[zerolog.Level]bool) string {
	ordered := make([]zerolog.Level, 0, len(levels))
	for level := range levels {
		ordered = append(ordered, level)
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	names := make([]string, 0, len(ordered))
	for _, level := range ordered {
		names = append(names, level.String())
	}
	return strings.Join(names, "|")
}

// FormatEventFields is the fields utils.FormatEvent writes for line, as a JSON object without the
// logger's level, time and message: event, schema, error when the call passes one, then each
// attribute as a string, under its key. TestFormatEventFields_AsFormatEventWritesThem holds it to the
// line FormatEvent writes.
func FormatEventFields(declared utils.DeclaredEvent, line FormatEventLine) []byte {
	var object bytes.Buffer
	logger := zerolog.New(&object)
	event := logger.Log().Str("event", declared.Name).Int("schema", declared.Schema)
	if line.Err {
		event = event.Err(errors.New("error"))
	}
	for _, attribute := range line.Attributes {
		if _, ok := attribute.Value.(utils.JSONBool); ok {
			event = event.Bool(attribute.Key, false)
			continue
		}
		event = event.Str(attribute.Key, "")
	}
	event.Send()
	return object.Bytes()
}

// MatchLine compares a line the router wrote with the event's catalog row: the line is at a level the
// row names, every field it carries besides the logger's level, time and message is one of the row's,
// in the row's order and of its JSON type, and it carries every field the row says is always present.
func MatchLine(event Event, line []byte) error {
	keys, err := orderedKeys(line)
	if err != nil {
		return err
	}
	last := -1
	carried := map[string]bool{}
	for _, key := range keys {
		if key.name == "level" || key.name == "time" || key.name == "message" {
			continue
		}
		index := fieldIndex(event.Fields, key.name)
		if index < 0 {
			return fmt.Errorf("%s: the line carries %s, which the catalog does not list", event.Name, key.name)
		}
		if index < last {
			return fmt.Errorf("%s: the line carries %s after %s, out of the catalog's order", event.Name, key.name, event.Fields[last].Name)
		}
		if event.Fields[index].Type != key.kind {
			return fmt.Errorf("%s: the line's %s is a %s; the catalog says %s", event.Name, key.name, key.kind, event.Fields[index].Type)
		}
		last = index
		carried[key.name] = true
	}
	for _, field := range event.Fields {
		if field.Always && !carried[field.Name] {
			return fmt.Errorf("%s: the line lacks %s, which the catalog says is always present", event.Name, field.Name)
		}
	}
	level, err := lineLevel(line)
	if err != nil {
		return err
	}
	for _, named := range strings.Split(event.Level, "|") {
		if named == level {
			return nil
		}
	}
	return fmt.Errorf("%s: the line is at %s; the catalog says %s", event.Name, level, event.Level)
}

func lineLevel(line []byte) (string, error) {
	var logged struct {
		Level string `json:"level"`
	}
	if err := json.Unmarshal(line, &logged); err != nil {
		return "", err
	}
	return logged.Level, nil
}
