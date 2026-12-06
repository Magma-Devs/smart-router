package telemetrycatalog

import (
	"bytes"
	"encoding/json"
	"fmt"

	zerolog "github.com/rs/zerolog"
)

// MarshalledObject is object's marshaller output alone: a logger with no level, time or message.
func MarshalledObject(object zerolog.LogObjectMarshaler) []byte {
	var line bytes.Buffer
	logger := zerolog.New(&line)
	logger.Log().EmbedObject(object).Send()
	return line.Bytes()
}

// MarshalledFields is ObjectFields of what one marshaller writes for full and for least.
func MarshalledFields(full, least zerolog.LogObjectMarshaler) ([]Field, error) {
	return ObjectFields(MarshalledObject(full), MarshalledObject(least))
}

// SetItems gives the field called name its Items. A name the marshaller did not write is an error:
// the full object left that field out.
func SetItems(fields []Field, name string, items []Field) error {
	for i := range fields {
		if fields[i].Name == name {
			fields[i].Items = items
			return nil
		}
	}
	return fmt.Errorf("field %q is not in the full object", name)
}

// ObjectFields reads the fields of a JSON object as a marshaller wrote them, in its order: full is the
// object with every field the marshaller can write, least the one with only the fields it always
// writes. Both are the marshaller's output alone, without a logger's level, time or message. An
// array or object field's Items are left for the caller, which knows the objects inside it.
func ObjectFields(full, least []byte) ([]Field, error) {
	fullKeys, err := orderedKeys(full)
	if err != nil {
		return nil, err
	}
	leastKeys, err := orderedKeys(least)
	if err != nil {
		return nil, err
	}
	always := map[string]bool{}
	for _, key := range leastKeys {
		always[key.name] = true
	}
	fields := make([]Field, 0, len(fullKeys))
	for _, key := range fullKeys {
		fields = append(fields, Field{Name: key.name, Type: key.kind, Always: always[key.name]})
	}
	for _, key := range leastKeys {
		if !containsField(fields, key.name) {
			return nil, fmt.Errorf("field %q is in the least object but not the full one", key.name)
		}
	}
	return fields, nil
}

func containsField(fields []Field, name string) bool {
	for _, field := range fields {
		if field.Name == name {
			return true
		}
	}
	return false
}

type jsonKey struct {
	name string
	kind string
}

// orderedKeys returns an object's top-level keys in order, each with the JSON type of its value.
func orderedKeys(object []byte) ([]jsonKey, error) {
	decoder := json.NewDecoder(bytes.NewReader(object))
	decoder.UseNumber()
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	if delim, ok := token.(json.Delim); !ok || delim != '{' {
		return nil, fmt.Errorf("not a JSON object: %s", object)
	}
	var keys []jsonKey
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		name, ok := token.(string)
		if !ok {
			return nil, fmt.Errorf("key %v is not a string", token)
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil, err
		}
		for _, seen := range keys {
			if seen.name == name {
				return nil, fmt.Errorf("key %q is written twice", name)
			}
		}
		keys = append(keys, jsonKey{name: name, kind: kindOf(value)})
	}
	return keys, nil
}

func kindOf(value json.RawMessage) string {
	trimmed := bytes.TrimSpace(value)
	if len(trimmed) == 0 {
		return "null"
	}
	switch trimmed[0] {
	case '"':
		return "string"
	case '{':
		return "object"
	case '[':
		return "array"
	case 't', 'f':
		return "boolean"
	case 'n':
		return "null"
	default:
		return "number"
	}
}
